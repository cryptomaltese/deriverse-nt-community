//! Execution-client integration tests (spec §1.4, §1.8, §1.9, §2.4),
//! offline over `common::ScriptedRpc`. The first tests pin the mock itself:
//! offline directory discovery, the per-send confirm scripts that drive
//! `TxSender`, and the sent-transaction decoder. The client tests follow:
//! factory, connect, the spec §1.8 account state, the task registry,
//! `submit_order` / `submit_order_list` (spec §1.4, §1.9), then the cancel
//! denials, modify, query, the reports, teardown and the reconnect re-poll
//! (spec §2.4, Invariants 16, 17), then resting orders with their cancel and
//! mass cancel (spec §1.9), then the fill path (spec §1.9): the order-state
//! read and the table at `connect`, an entry's order, settle, scan and
//! re-base, the hint, the order-status reports, and what a resting order
//! costs the endpoint.

mod common;

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::offset_of;
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use solana_pubkey::Pubkey;

use nautilus_common::cache::{Cache, CacheView};
use nautilus_common::clients::ExecutionClient;
use nautilus_common::clock::VirtualClock;
use nautilus_common::factories::ExecutionClientFactory;
use nautilus_common::live::runner::replace_exec_event_sender;
use nautilus_common::messages::execution::{
    BatchCancelOrders, BatchModifyOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
    GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
    ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
};
use nautilus_common::messages::{ExecutionEvent, ExecutionReport};
use nautilus_core::{Params, UnixNanos, UUID4};
use nautilus_model::enums::{
    AccountType, AssetClass, ContingencyType, LiquiditySide, OmsType, OrderSide, OrderStatus,
    TimeInForce, TriggerType,
};
use nautilus_model::events::{
    AccountState, OrderAccepted, OrderCanceled, OrderEventAny, OrderPendingCancel,
    OrderPendingUpdate, OrderSubmitted,
};
use nautilus_model::identifiers::{
    ClientId as NtClientId, ClientOrderId, InstrumentId, OrderListId, StrategyId, Symbol,
    VenueOrderId,
};
use nautilus_model::instruments::{CryptoPerpetual, InstrumentAny, PerpetualContract};
use nautilus_model::orders::{
    LimitOrder, MarketOrder, Order, OrderAny, OrderList, StopMarketOrder,
};
use nautilus_model::reports::OrderStatusReport;
use nautilus_model::types::{AccountBalance, Currency, Money, Price, Quantity};
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::task::AbortHandle;

use deriverse_nt::common::consts::{
    DERIVERSE_VENUE, INSTR_SNAPSHOT_LEN, MEMO_PROGRAM_ID, MEMO_TEXT, PROGRAM_ID, PROGRAM_VERSION,
    USDC_MINT, WSOL_MINT,
};
use deriverse_nt::config::{DeriverseDataClientConfig, DeriverseExecClientConfig};
use deriverse_nt::data::instrument_from_meta;
use deriverse_nt::decode::client::{decode_client_primary, spot_orders_records};
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::decode::logs::{LOG_TRUNCATED, PROGRAM_DATA_PREFIX};
use deriverse_nt::decode::spot::spot_client_info;
use deriverse_nt::execution::{
    venue_order_id, DeriverseExecutionClient, Entry, OrderTable, ACCOUNT_STATE_INTERVAL_SECS,
    ACCOUNT_STATE_ROUNDS, BLOCKHASH_REFRESH_MS_MAX, BLOCKHASH_REFRESH_MS_MIN,
    BLOCKHASH_REUSE_MAX_AGE_MS, DERIVERSE_EXPIRED, DERIVERSE_MODIFY_IN_FLIGHT,
    DERIVERSE_NOT_RESTING, DERIVERSE_NO_MODIFY, DERIVERSE_NO_QUOTE, DERIVERSE_PROGRAM_ERROR,
    DERIVERSE_SUBMIT_ERROR, FILL_REPORTS_MAX, HINT_ATTEMPTS, HINT_KEPT_MAX, HISTORY_SCAN_MAX,
};
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use deriverse_nt::rpc::http::definitive_reject;
use deriverse_nt::rpc::{SendError, SignatureEntry, SignatureStatus, SolanaRpc, TransactionRead};
use deriverse_nt::tx::accounts::{
    resolve_directory, resolve_instrument_lut, spot_client_infos_address, VenueContext,
};
use deriverse_nt::tx::build::{NewSpotOrderArgs, TxBuilder, VersionedTransaction};
use deriverse_nt::tx::keys::signer_pubkey;
use deriverse_nt::tx::send::{
    SubmitOutcome, TxSender, Wakes, ROOTING_MARGIN_SLOTS, WAKE_REREADS, WAKE_REREAD_MS,
};

use bytemuck::Zeroable;
use drv_models::instruction_data::{
    SpotMassCancelData, SpotOrderCancelData, SpotQuotesReplaceData, SpotQuotesReplaceDataV2,
};
use drv_models::log::{
    log_type, PlaceSwapOrderReport, SpotFeesReport, SpotFillOrderReport, SpotMassCancelReport,
    SpotNewOrderReport, SpotOrderCancelReport, SpotOrderRevokeReport, SpotPlaceMassCancelReport,
    SpotPlaceOrderReport,
};
use drv_models::new_types::client::ClientId;
use drv_models::new_types::instrument::InstrId;
use drv_models::state::instrument::InstrAccountHeader;
use drv_models::state::spots::spot_infos::SpotClientInfo;
use drv_models::state::types::account_type::AccountType as DrvAccountType;
use drv_models::state::types::quote_status::QuoteOrder;
use drv_models::state::types::quote_status_v2::QuoteOrderPacked;
use drv_models::state::types::OrderSide as DrvSide;
use drv_models::state::types::{AssetRecord, AssetType, CappedI64};

use common::{
    account_id, blockhash, capture_logs, captured_logs, client_primary_bytes, confirmed_status,
    drain, eventually, fixture_logs, instr0_pubkey, instr_snapshot_with_tob, mass_replace_lines,
    order_account_addresses, partial_replace_lines, program_data_lines, script_order_state,
    script_order_state_row_kept, sent_blockhash, sent_instructions, sent_new_spot_order,
    signing_key, spot_client_infos_bytes, test_client, test_client_hinted, test_client_with,
    token_account, trader_id, tx_signature, venue_invocations, HintFeed, Method, ScriptedRpc,
    SendScript, Seq, BLOCKHASH_LVBH, BLOCKHASH_SLOT, SLOT_A, TX_SLOT, USDC_TOKEN_ID, WSOL_TOKEN_ID,
};

/// The tasks of a connected client with nothing in flight: the account-state
/// interval and the order-state interval (spec Invariant 17).
const IDLE_TASKS: usize = 2;

fn program_id() -> Pubkey {
    Pubkey::from_str(PROGRAM_ID).expect("program id")
}

async fn fixture_ctx(rpc: &ScriptedRpc) -> VenueContext {
    let dir = resolve_directory(rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("offline directory");
    VenueContext::new(dir, signer_pubkey(&signing_key()))
}

fn builder(ctx: &VenueContext) -> TxBuilder<'_> {
    TxBuilder {
        ctx,
        compute_unit_limit: 400_000,
        compute_unit_price_microlamports: 1_000,
        memo_tag: false,
    }
}

fn spot_ioc_tx(ctx: &VenueContext, side: u8, qty_raw: i64) -> VersionedTransaction {
    let b = builder(ctx);
    let ix = b
        .new_spot_order_ix_raw(
            &NewSpotOrderArgs {
                instr_id: 0,
                side,
                ioc: 1,
                order_type: 0,
                price: 76.72,
                qty: 0.0,
                edge_price: 0.0,
            },
            76_720_000_000,
            qty_raw,
        )
        .expect("spot order ix");
    b.build_signed_tx(&[ix], &signing_key(), &blockhash(), &[])
        .expect("signed tx")
}

#[tokio::test]
async fn scripted_rpc_resolves_directory_offline() {
    let rpc = ScriptedRpc::mainnet();
    let dir = resolve_directory(&rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("offline directory");

    assert_eq!(dir.tokens.len(), 2);
    let usdc = &dir.tokens[&USDC_TOKEN_ID];
    let wsol = &dir.tokens[&WSOL_TOKEN_ID];
    assert_eq!(
        (usdc.mint.to_string().as_str(), usdc.decimals),
        (USDC_MINT, 6)
    );
    assert_eq!(
        (wsol.mint.to_string().as_str(), wsol.decimals),
        (WSOL_MINT, 9)
    );

    assert_eq!(dir.instruments.len(), 1);
    let m = &dir.instruments[&0];
    assert_eq!(m.account.to_string(), instr0_pubkey());
    assert_eq!(
        (
            m.asset_token_id,
            m.crncy_token_id,
            m.asset_decs,
            m.crncy_decs
        ),
        (WSOL_TOKEN_ID, USDC_TOKEN_ID, 9, 6)
    );
    assert_eq!(rpc.calls(Method::GetProgramAccounts), 1);

    // The 6-dp variant differs from the mainnet instrument in the asset
    // decimals only.
    let dir6 = resolve_directory(&ScriptedRpc::mainnet_6dp(), &program_id(), PROGRAM_VERSION)
        .await
        .expect("offline 6-dp directory");
    let m6 = &dir6.instruments[&0];
    assert_eq!(
        (
            m6.asset_token_id,
            m6.crncy_token_id,
            m6.asset_decs,
            m6.crncy_decs
        ),
        (WSOL_TOKEN_ID, USDC_TOKEN_ID, 6, 6)
    );
    assert_eq!(m6.account, m.account);
}

#[tokio::test]
async fn the_directory_is_one_program_scan_and_one_read_of_its_token_accounts() {
    let rpc = ScriptedRpc::mainnet();
    resolve_directory(&rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("offline directory");

    assert_eq!(rpc.calls(Method::GetProgramAccounts), 1);
    let mut asked = rpc.multi_calls();
    assert_eq!(asked.len(), 1);
    asked[0].sort();
    let mut want = [WSOL_MINT, USDC_MINT].map(|m| token_account(&Pubkey::from_str(m).unwrap()));
    want.sort();
    assert_eq!(asked[0], want);
}

#[tokio::test]
async fn an_instrument_over_a_token_with_no_registry_account_is_skipped() {
    capture_logs();
    let rpc = ScriptedRpc::mainnet();
    let instr0 = instr_snapshot_with_tob(1, 2);
    let mut instr1 = instr0.clone();
    for (at, value) in [
        (offset_of!(InstrAccountHeader, instr_id), 1u32),
        (offset_of!(InstrAccountHeader, asset_token_id), 3),
    ] {
        instr1[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }
    let at = offset_of!(InstrAccountHeader, asset_mint);
    instr1[at..at + 32].copy_from_slice(&[42u8; 32]);
    let instr1_account = Pubkey::new_from_array([41u8; 32]).to_string();
    rpc.set_program_accounts(
        DrvAccountType::Instr as u32,
        vec![(instr0_pubkey(), instr0), (instr1_account, instr1)],
    );

    let dir = resolve_directory(&rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("directory");

    assert_eq!(dir.instruments.keys().copied().collect::<Vec<_>>(), [0]);
    assert!(captured_logs().iter().any(|(level, line)| {
        *level == log::Level::Warn && line.contains("instrument 1 (tokens 3/1) is over a token")
    }));
}

#[tokio::test]
async fn directory_drops_every_instrument_whose_symbol_another_builds() {
    // Tokens 3 and 4: two uncurated mints alike in their first four base58
    // characters, so both tickers are one `MINT` prefix. They differ in byte
    // 27, the last one a registry account's address takes from its mint.
    // Token 5 has its own prefix.
    capture_logs();
    let rpc = ScriptedRpc::mainnet();
    let alike_a = Pubkey::new_from_array([42u8; 32]);
    let mut b = [42u8; 32];
    b[27] = 43;
    let alike_b = Pubkey::new_from_array(b);
    let own = Pubkey::new_from_array([7u8; 32]);
    assert_eq!(alike_a.to_string()[..4], alike_b.to_string()[..4]);
    assert_ne!(alike_a.to_string()[..4], own.to_string()[..4]);
    // Instrument i (1..=3) trades token i + 2 against USDC.
    let mut instrs = vec![(instr0_pubkey(), instr_snapshot_with_tob(1, 2))];
    for (instr_id, mint) in [(1u32, alike_a), (2, alike_b), (3, own)] {
        rpc.set_token(instr_id + 2, &mint, &Pubkey::default(), 9);
        let mut snap = instr_snapshot_with_tob(1, 2);
        for (at, value) in [
            (offset_of!(InstrAccountHeader, instr_id), instr_id),
            (offset_of!(InstrAccountHeader, asset_token_id), instr_id + 2),
        ] {
            snap[at..at + 4].copy_from_slice(&value.to_le_bytes());
        }
        let at = offset_of!(InstrAccountHeader, asset_mint);
        snap[at..at + 32].copy_from_slice(mint.as_ref());
        instrs.push((
            Pubkey::new_from_array([40 + instr_id as u8; 32]).to_string(),
            snap,
        ));
    }
    rpc.set_program_accounts(DrvAccountType::Instr as u32, instrs);

    let dir = resolve_directory(&rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("directory");

    assert_eq!(
        dir.tokens.keys().copied().collect::<Vec<_>>(),
        [USDC_TOKEN_ID, WSOL_TOKEN_ID, 3, 4, 5]
    );
    assert_eq!(dir.instruments.keys().copied().collect::<Vec<_>>(), [0, 3]);
    let warns: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, _)| *level == log::Level::Warn)
        .map(|(_, line)| line)
        .collect();
    for (i, j, mint_i, mint_j) in [(1, 2, alike_a, alike_b), (2, 1, alike_b, alike_a)] {
        assert!(
            warns.iter().any(|l| l.contains(&format!(
                "instruments {i} (mints {mint_i}/{USDC_MINT}) and {j} (mints {mint_j}/{USDC_MINT})"
            )) && l.ends_with(&format!(": {i} skipped"))),
            "{warns:?}"
        );
    }
}

#[tokio::test]
async fn scripted_rpc_drives_tx_sender_to_confirmed_and_expired() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let ctx = fixture_ctx(&rpc).await;
    let logs = fixture_logs("tx_2m7vZAmp");
    // Send 1 confirms with the fixture logs. Send 2 fails at transport
    // level and never lands: the first ledger answer comes from a node
    // one slot short of slot_A + ROOTING_MARGIN_SLOTS (no proof), the
    // second from a node at the margin (proof).
    let mut expires = SendScript::expires();
    expires.searched = Seq::of([
        (SLOT_A + ROOTING_MARGIN_SLOTS - 1, None),
        (SLOT_A + ROOTING_MARGIN_SLOTS, None),
    ]);
    rpc.set_send_scripts(vec![
        SendScript::confirmed(438_307_779, logs.clone()),
        expires,
    ]);
    rpc.push_send(Ok(()));
    rpc.push_send(Err(SendError::Transport("connection reset".to_string())));

    let dyn_rpc: Arc<dyn SolanaRpc> = rpc.clone();
    let sender = TxSender {
        rpc: Arc::clone(&dyn_rpc),
        send_rpc: dyn_rpc,
        fallback: None,
        poll_interval_ms: 1,
        wakes: Wakes::default(),
    };
    let tx1 = spot_ioc_tx(&ctx, 0, 1_000);
    let tx2 = spot_ioc_tx(&ctx, 1, 2_000);
    assert_ne!(tx1.signature_base58(), tx2.signature_base58());

    assert_eq!(
        sender.submit_and_confirm(&tx1, BLOCKHASH_LVBH).await,
        SubmitOutcome::Confirmed {
            slot: 438_307_779,
            venue_instructions: venue_invocations(&logs),
            logs,
            err: None,
        }
    );
    assert_eq!(rpc.calls(Method::GetEpochInfo), 0);

    assert_eq!(
        sender.submit_and_confirm(&tx2, BLOCKHASH_LVBH).await,
        SubmitOutcome::Expired
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 2);
    assert_eq!(rpc.sent(), vec![tx1.base64(), tx2.base64()]);
    assert_eq!(rpc.calls(Method::GetSignatureStatus), 3);
    assert_eq!(rpc.calls(Method::GetEpochInfo), 1);
    assert_eq!(rpc.calls(Method::GetSignatureStatusSearched), 2);
    assert_eq!(rpc.calls(Method::GetTransaction), 1);
    assert_eq!(rpc.answer_times(Method::GetTransaction).len(), 1);
}

#[tokio::test]
async fn sent_tx_decodes_back_to_new_spot_order_data() {
    let rpc = ScriptedRpc::mainnet();
    let ctx = fixture_ctx(&rpc).await;
    let meta = ctx.dir.instruments[&0].clone();
    let b = builder(&ctx);
    let ix = b
        .new_spot_order_ix_raw(
            &NewSpotOrderArgs {
                instr_id: 0,
                side: 1,
                ioc: 1,
                order_type: 0,
                price: 76.72,
                qty: 0.064_514_173,
                edge_price: 0.0,
            },
            76_720_000_000,
            64_514_173,
        )
        .unwrap();

    // A LUT holding every non-signer account of the order, read through the
    // scripted account map: the sent message is LUT-compressed.
    let mut lut = vec![0u8; 56];
    for a in ix.accounts.iter().filter(|a| !a.is_signer) {
        lut.extend_from_slice(a.pubkey.as_ref());
    }
    rpc.set_account(&meta.lut_address.to_string(), &[7], lut);
    let resolved = resolve_instrument_lut(&rpc, &meta).await.unwrap();
    assert_eq!(resolved.addresses.len(), ix.accounts.len() - 1);

    let (hash, lvbh, _) = rpc.get_latest_blockhash().await.unwrap();
    assert_eq!(
        (hash.as_str(), lvbh),
        (blockhash().as_str(), BLOCKHASH_LVBH)
    );
    let tx = b
        .build_signed_tx(&[ix], &signing_key(), &hash, &[resolved])
        .unwrap();
    let sig = rpc.send_transaction(&tx.base64()).await.unwrap();
    assert_eq!(sig, tx.signature_base58());

    let sent = rpc.sent();
    assert_eq!(sent, vec![tx.base64()]);
    let d = sent_new_spot_order(&sent[0]);
    assert_eq!((d.tag, d.ioc, d.order_type, d.side), (12, 1, 0, 1));
    assert_eq!(d.instr_id.0, 0);
    assert_eq!(d.price, 76_720_000_000);
    assert_eq!(d.amount.value, 64_514_173);
    assert_eq!(d.edge_price, 0);
}

#[tokio::test]
async fn scripted_accounts_and_venue_builders_round_trip() {
    let rpc = ScriptedRpc::mainnet();

    // Per-pubkey slot sequence (the last slot repeats), data_slice applied
    // and recorded per call.
    let records = [
        AssetRecord {
            asset_id: AssetType::Token as u32 | WSOL_TOKEN_ID,
            temp_id: 0,
            value: 5_000_000,
        },
        AssetRecord {
            asset_id: AssetType::SpotOrders as u32,
            temp_id: 3,
            value: 0,
        },
    ];
    let primary = client_primary_bytes(&records);
    rpc.set_account(
        "ClientPrimary1111111111111111111111111111111",
        &[105, 101],
        primary.clone(),
    );
    let (slot, bytes) = rpc
        .get_account_info("ClientPrimary1111111111111111111111111111111", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((slot, bytes.len()), (105, primary.len()));
    let (slot, bytes) = rpc
        .get_account_info(
            "ClientPrimary1111111111111111111111111111111",
            Some((0, 280)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!((slot, bytes.as_slice()), (101, &primary[..280]));
    let (slot, _) = rpc
        .get_account_info("ClientPrimary1111111111111111111111111111111", None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(slot, 101);
    assert!(rpc
        .get_account_info("Absent", None)
        .await
        .unwrap()
        .is_none());
    rpc.set_account_info_failure("Absent", true);
    assert!(rpc.get_account_info("Absent", None).await.is_err());
    assert_eq!(
        rpc.account_calls(),
        vec![
            (
                "ClientPrimary1111111111111111111111111111111".to_string(),
                None
            ),
            (
                "ClientPrimary1111111111111111111111111111111".to_string(),
                Some((0, 280))
            ),
            (
                "ClientPrimary1111111111111111111111111111111".to_string(),
                None
            ),
            ("Absent".to_string(), None),
            ("Absent".to_string(), None),
        ]
    );

    // client_primary_bytes decodes through the crate decoder.
    let (header, recs) = decode_client_primary(&primary, PROGRAM_VERSION).unwrap();
    assert_eq!(header.id, ClientId(65));
    assert_eq!(recs.len(), 2);
    assert_eq!(spot_orders_records(&recs), vec![(0, 3)]);

    // spot_client_infos_bytes: row temp_id at 24 + 64·temp_id.
    let row = SpotClientInfo {
        client: ClientId(65),
        avail_asset_tokens: CappedI64 { value: 11 },
        in_orders_crncy_tokens: CappedI64 { value: 22 },
        ..SpotClientInfo::zeroed()
    };
    let infos = spot_client_infos_bytes(&[SpotClientInfo::zeroed(), row]);
    assert_eq!(infos.len(), 24 + 2 * 64);
    let got = spot_client_info(&infos, PROGRAM_VERSION, 0, 1).unwrap();
    assert_eq!(got.client, ClientId(65));
    assert_eq!(got.avail_asset_tokens.value, 11);
    assert_eq!(got.in_orders_crncy_tokens.value, 22);
    assert!(spot_client_info(&infos, PROGRAM_VERSION, 1, 1).is_err());

    // instr_snapshot_with_tob: spot ladder level 0; a zero px empties the
    // ladder (spec §1.3).
    let snap = decode_instr_account(
        &instr_snapshot_with_tob(76_000_000_000, 0),
        0,
        PROGRAM_VERSION,
    )
    .unwrap();
    assert_eq!(snap.spot_bids.top().unwrap().px, 76_000_000_000);
    assert_eq!(snap.spot_asks.len, 0);
    let snap = decode_instr_account(
        &instr_snapshot_with_tob(76_000_000_000, 76_100_000_000),
        0,
        PROGRAM_VERSION,
    )
    .unwrap();
    assert_eq!(snap.spot_asks.top().unwrap().px, 76_100_000_000);

    // program_data_lines re-frames the fixture's own report payloads.
    let logs = fixture_logs("tx_2m7vZAmp");
    let payloads: Vec<Vec<u8>> = logs
        .iter()
        .filter_map(|l| l.strip_prefix(PROGRAM_DATA_PREFIX))
        .map(|b64| {
            base64::engine::general_purpose::STANDARD
                .decode(b64)
                .unwrap()
        })
        .collect();
    assert_eq!(payloads.len(), 4);
    let framed = program_data_lines(&payloads.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let data_lines = |v: &[String]| -> Vec<String> {
        v.iter()
            .filter(|l| l.starts_with(PROGRAM_DATA_PREFIX))
            .cloned()
            .collect()
    };
    assert_eq!(data_lines(&framed), data_lines(&logs));
    assert_eq!(framed.len(), 6);
    assert!(framed[0].ends_with("invoke [1]") && framed[5].ends_with("success"));
}

// ── Client: factory, connect, account state (spec §1.8, §2.4) ──

fn token_row(token_id: u32, value: i64) -> AssetRecord {
    AssetRecord {
        asset_id: AssetType::Token as u32 | token_id,
        temp_id: 0,
        value,
    }
}

/// Instrument 0's `SpotOrders` row.
fn spot_orders_row(temp_id: u32) -> AssetRecord {
    AssetRecord {
        asset_id: AssetType::SpotOrders as u32,
        temp_id,
        value: 0,
    }
}

/// Our `SpotClientInfo` (client 65): available and in-orders, asset then
/// crncy, raw.
fn our_row(avail: (i64, i64), in_orders: (i64, i64)) -> SpotClientInfo {
    SpotClientInfo {
        client: ClientId(65),
        avail_asset_tokens: CappedI64 { value: avail.0 },
        avail_crncy_tokens: CappedI64 { value: avail.1 },
        in_orders_asset_tokens: CappedI64 { value: in_orders.0 },
        in_orders_crncy_tokens: CappedI64 { value: in_orders.1 },
        ..SpotClientInfo::zeroed()
    }
}

/// Instrument 0's `SpotClientInfos` account with `row` at `temp_id`.
fn infos_with(temp_id: usize, row: SpotClientInfo) -> Vec<u8> {
    let mut rows = vec![SpotClientInfo::zeroed(); temp_id + 1];
    rows[temp_id] = row;
    spot_client_infos_bytes(&rows)
}

/// The fixture venue's context for `signing_key()`, resolved on its own
/// mock so the client's mock counts only the client's calls.
async fn venue_ctx() -> VenueContext {
    fixture_ctx(&ScriptedRpc::mainnet()).await
}

fn account_states(events: &[ExecutionEvent]) -> Vec<AccountState> {
    events
        .iter()
        .filter_map(|e| match e {
            ExecutionEvent::Account(s) => Some(s.clone()),
            _ => None,
        })
        .collect()
}

fn query() -> QueryAccount {
    QueryAccount::new(
        trader_id(),
        Some(exec_client_id()),
        account_id(),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn assert_balance(b: &AccountBalance, total: f64, locked: f64, free: f64) {
    assert_eq!(
        (b.total, b.locked, b.free),
        (
            Money::new(total, b.currency),
            Money::new(locked, b.currency),
            Money::new(free, b.currency)
        ),
        "{}",
        b.currency.code
    );
}

#[tokio::test]
async fn factory_builds_cash_netting_core_without_base_currency() {
    let factory = DeriverseExecutionClientFactory::new(account_id());
    assert_eq!(
        (factory.name(), factory.config_type()),
        ("DERIVERSE", "DeriverseExecClientConfig")
    );
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = factory.core(trader_id(), "DERIVERSE", CacheView::new(cache.clone()));
    assert_eq!(
        (core.oms_type, core.account_type, core.base_currency),
        (OmsType::Netting, AccountType::Cash, None)
    );
    assert_eq!(
        (core.trader_id, core.client_id, core.venue, core.account_id),
        (
            trader_id(),
            exec_client_id(),
            *DERIVERSE_VENUE,
            account_id()
        )
    );

    let mut client = factory
        .create(
            trader_id(),
            "DERIVERSE",
            &DeriverseExecClientConfig::default(),
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .expect("create does no I/O");
    assert_eq!(client.client_id(), exec_client_id());
    assert_eq!(client.account_id(), account_id());
    assert_eq!(client.venue(), *DERIVERSE_VENUE);
    assert_eq!(client.oms_type(), OmsType::Netting);
    assert!(!client.is_connected());

    // The emitter's AccountState carries the same account.
    let (sender, mut rx) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    client.start().unwrap();
    client
        .generate_account_state(Vec::new(), Vec::new(), true, UnixNanos::default(), None)
        .unwrap();
    let states = account_states(&drain(&mut rx));
    assert_eq!(states.len(), 1);
    assert_eq!(
        (
            states[0].account_id,
            states[0].account_type,
            states[0].base_currency
        ),
        (account_id(), AccountType::Cash, None)
    );

    assert!(factory
        .create(
            trader_id(),
            "DERIVERSE",
            &DeriverseDataClientConfig::default(),
            CacheView::new(cache),
            Rc::new(RefCell::new(VirtualClock::new())),
        )
        .is_err());
}

#[tokio::test]
async fn connect_skips_a_spot_orders_row_outside_the_directory() {
    // Instrument 9 is not in the directory (e.g. dropped as a symbol
    // collider): its row is skipped with one warn, and the read goes on.
    capture_logs();
    let ctx = venue_ctx().await;
    let meta = &ctx.dir.instruments[&0];
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, meta).to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[200],
        client_primary_bytes(&[
            token_row(USDC_TOKEN_ID, 12_340_000),
            AssetRecord {
                asset_id: AssetType::SpotOrders as u32 | 9,
                temp_id: 4,
                value: 0,
            },
            spot_orders_row(1),
        ]),
    );
    rpc.set_account(&infos, &[200], infos_with(1, our_row((0, 0), (0, 0))));

    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert!(client.is_connected());
    assert_eq!(rpc.account_calls(), [(meta.lut_address.to_string(), None)]);
    assert_eq!(
        rpc.account_state_calls(),
        [vec![primary.clone()], vec![primary, infos]]
    );
    assert_eq!(account_states(&drain(&mut rx)).len(), 1);
    let warns: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, line)| *level == log::Level::Warn && line.contains("SpotOrders row"))
        .map(|(_, line)| line)
        .collect();
    assert_eq!(
        warns,
        [
            "deriverse: SpotOrders row of instr 9 (temp_id 4) is outside the venue directory: \
             skipped; its available and in-orders tokens are not in the AccountState, nor its \
             resting orders in the status reports [log:outside-row-skip]"
        ]
    );
}

#[tokio::test]
async fn connect_resolves_directory_and_emits_account_state() {
    let ctx = venue_ctx().await;
    let meta = &ctx.dir.instruments[&0];
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, meta).to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[200],
        client_primary_bytes(&[
            token_row(WSOL_TOKEN_ID, 5_000_000),
            token_row(USDC_TOKEN_ID, 12_340_000),
            spot_orders_row(1),
        ]),
    );
    rpc.set_account(
        &infos,
        &[200],
        infos_with(1, our_row((1_000_000, 660_000), (0, 2_000_000))),
    );

    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert!(client.is_connected());
    assert_eq!(rpc.calls(Method::GetProgramAccounts), 1);
    assert_eq!(rpc.account_calls(), [(meta.lut_address.to_string(), None)]);
    // The ClientPrimary account alone, then with the SpotClientInfos
    // account its row names.
    assert_eq!(
        rpc.account_state_calls(),
        [vec![primary.clone()], vec![primary, infos]]
    );

    let states = account_states(&drain(&mut rx));
    assert_eq!(states.len(), 1);
    let s = &states[0];
    assert_eq!(
        (s.account_id, s.account_type, s.base_currency, s.is_reported),
        (account_id(), AccountType::Cash, None, true)
    );
    assert!(s.margins.is_empty());
    let codes: Vec<&str> = s
        .balances
        .iter()
        .map(|b| b.currency.code.as_str())
        .collect();
    assert_eq!(codes, ["USDC", "WSOL"]);
    // USDC: R 12.34 + A 0.66 free, O 2 locked; WSOL: R 0.005 + A 0.001.
    assert_balance(&s.balances[0], 15.0, 2.0, 13.0);
    assert_balance(&s.balances[1], 0.006, 0.0, 0.006);
    assert_eq!(
        (
            s.balances[0].currency.precision,
            s.balances[1].currency.precision
        ),
        (8, 9)
    );
    // After the directory's token read, the account-state read's second
    // reply; the order-state read follows.
    let read_answer = rpc.answer_times(Method::GetMultipleAccounts)[2];
    assert!(s.ts_event.as_u64() >= read_answer);
    assert_eq!(client.last_read_slot(), 200);
    assert_eq!(client.task_count(), IDLE_TASKS, "the two intervals only");
}

#[tokio::test]
async fn connect_with_absent_client_primary_emits_no_account_state() {
    let address = venue_ctx().await.client_primary.to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache) = test_client(rpc);
    capture_logs();
    client
        .connect()
        .await
        .expect("connect without a ClientPrimary account");
    assert!(client.is_connected());
    assert!(account_states(&drain(&mut rx)).is_empty());
    let warns: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Warn && msg.contains(&address))
        .map(|(_, msg)| msg)
        .collect();
    assert_eq!(warns.len(), 1, "{warns:?}");
    assert!(warns[0].contains("drv-setup"), "{}", warns[0]);
}

#[tokio::test]
async fn connect_rpc_failure_is_err() {
    let ctx = venue_ctx().await;
    let primary = ctx.client_primary.to_string();

    // The ClientPrimary read fails.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account_info_failure(&primary, true);
    let (mut client, mut rx, _cache) = test_client(rpc);
    assert!(client.connect().await.is_err());
    assert!(!client.is_connected());
    assert_eq!(client.task_count(), 0);
    assert!(drain(&mut rx).is_empty());

    // A SpotClientInfo row of another client (spec §1.8), in the reply
    // whose ClientPrimary rows name it.
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(&primary, &[10], client_primary_bytes(&[spot_orders_row(0)]));
    let mut theirs = our_row((1, 1), (0, 0));
    theirs.client = ClientId(66);
    rpc.set_account(&infos, &[10], infos_with(0, theirs));
    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    let err = client.connect().await.unwrap_err();
    assert!(
        format!("{err:#}").contains("SpotClientInfo of instr 0 belongs to client 66, not 65"),
        "{err:#}"
    );
    // After the directory's token read.
    assert_eq!(
        rpc.multi_calls()[1..],
        [vec![primary.clone()], vec![primary.clone(), infos]]
    );
    assert!(!client.is_connected());
    assert!(drain(&mut rx).is_empty());

    // Directory discovery fails on an empty venue.
    let (mut client, _rx, _cache) = test_client(Arc::new(ScriptedRpc::empty()));
    assert!(client.connect().await.is_err());
    assert!(!client.is_connected());

    // No keypair path and no injected signer.
    let core = DeriverseExecutionClientFactory::new(account_id()).core(
        trader_id(),
        "DERIVERSE",
        CacheView::new(Rc::new(RefCell::new(Cache::default()))),
    );
    let mut client = DeriverseExecutionClient::new(core, DeriverseExecClientConfig::default())
        .expect("new does no I/O");
    let e = client.connect().await.unwrap_err();
    assert!(format!("{e:#}").contains("keypair_path"), "{e:#}");
}

/// At 10 000 bps or more a MARKET sell's bound is zero or below (spec §1.4
/// `P_mkt`): no client is built from such a config, by hand or by the
/// factory.
#[tokio::test]
async fn no_client_is_built_at_a_market_slippage_of_10_000_bps_or_more() {
    let factory = DeriverseExecutionClientFactory::new(account_id());
    let cache = || CacheView::new(Rc::new(RefCell::new(Cache::default())));
    for (bps, builds) in [(9_999, true), (10_000, false), (u32::MAX, false)] {
        let config = DeriverseExecClientConfig {
            market_slippage_bps: bps,
            ..Default::default()
        };
        let by_hand = DeriverseExecutionClient::new(
            factory.core(trader_id(), "DERIVERSE", cache()),
            config.clone(),
        )
        .map(|_| ());
        let by_factory = factory
            .create(
                trader_id(),
                "DERIVERSE",
                &config,
                cache(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .map(|_| ());
        for (how, built) in [("new", by_hand), ("factory", by_factory)] {
            assert_eq!(built.is_ok(), builds, "{how} at {bps}");
            if let Err(e) = built {
                let text = e.to_string();
                assert!(
                    text.contains("market_slippage_bps") && text.contains(&bps.to_string()),
                    "{how}: {text}"
                );
            }
        }
    }
}

/// Spec §2.5: the order-state interval's first tick is at `now` plus it; an
/// interval past the clock's range builds no client. 0 is read as 1.
#[tokio::test]
async fn no_client_is_built_at_an_order_state_interval_past_the_clock_s_range() {
    let factory = DeriverseExecutionClientFactory::new(account_id());
    let cache = || CacheView::new(Rc::new(RefCell::new(Cache::default())));
    for (secs, builds) in [(0, true), (5, true), (u64::MAX, false)] {
        let config = DeriverseExecClientConfig {
            order_state_interval_secs: secs,
            ..Default::default()
        };
        let built = DeriverseExecutionClient::new(
            factory.core(trader_id(), "DERIVERSE", cache()),
            config.clone(),
        )
        .map(|_| ());
        assert_eq!(built.is_ok(), builds, "at {secs}");
        if let Err(e) = built {
            let text = e.to_string();
            assert!(text.contains("order_state_interval_secs"), "{text}");
        }
    }
}

/// Spec §1.8: a read's accounts are whole accounts of one reply, and its
/// slot is that reply's `context.slot`: here the second round's, the first
/// having asked for the ClientPrimary account alone at an earlier slot.
#[tokio::test]
async fn account_read_is_whole_accounts_of_one_reply_at_its_slot() {
    let ctx = venue_ctx().await;
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[105, 107],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 1_000_000), spot_orders_row(3)]),
    );
    rpc.set_account(&infos, &[107], infos_with(3, our_row((0, 0), (0, 0))));

    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert_eq!(
        rpc.account_state_calls(),
        [vec![primary.clone()], vec![primary, infos]]
    );
    assert_eq!(rpc.account_calls().len(), 1, "the LUT's only");
    assert_eq!(account_states(&drain(&mut rx)).len(), 1);
    assert_eq!(client.last_read_slot(), 107);
}

/// Spec §1.8, §4: a read whose ClientPrimary rows change between every two
/// of its rounds fails after `ACCOUNT_STATE_ROUNDS` replies, here
/// `connect`'s `Err`. The control: rows that change one round less settle at
/// the last round.
#[tokio::test]
async fn an_account_state_read_whose_rows_never_settle_fails_after_its_rounds() {
    let ctx = venue_ctx().await;
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    let primary_at = |temp_id| client_primary_bytes(&[spot_orders_row(temp_id)]);
    let ours = our_row((0, 0), (0, 0));
    for (changes, settles) in [
        (ACCOUNT_STATE_ROUNDS - 1, false),
        (ACCOUNT_STATE_ROUNDS - 2, true),
    ] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        rpc.set_account(&primary, &[200], primary_at(1));
        rpc.set_account(
            &infos,
            &[200],
            spot_client_infos_bytes(&[SpotClientInfo::zeroed(), ours, ours, ours]),
        );
        // After each reply, the row moves to the next temp_id.
        rpc.land_after_reads_of(
            &primary,
            (2..2 + changes)
                .map(|temp_id| vec![(primary.clone(), primary_at(temp_id))])
                .collect(),
        );
        let (mut client, mut rx, _cache) = test_client(rpc.clone());
        let connected = client.connect().await;
        assert_eq!(
            rpc.account_state_calls().len(),
            ACCOUNT_STATE_ROUNDS as usize,
            "{settles}"
        );
        if settles {
            connected.expect("settles at the last round");
            assert_eq!(account_states(&drain(&mut rx)).len(), 1);
        } else {
            let err = connected.expect_err("never settles");
            let text = format!("rows changed between every two of {ACCOUNT_STATE_ROUNDS}");
            assert!(format!("{err:#}").contains(&text), "{err:#}");
            assert!(!client.is_connected());
            assert!(drain(&mut rx).is_empty());
        }
    }
}

/// Spec §1.8: the accounts of a read are of one chain state. A transaction
/// of ours lands after the read's first reply: the cancel of our resting
/// ask of 0.15 WSOL, whose tokens go from the orders row's in-orders back
/// to the ClientPrimary Token row, or the placement of that ask, the
/// reverse. The `AccountState` holds the WSOL of the state before the
/// transaction or of the state after it, 1.15 in total either way.
#[tokio::test]
async fn an_account_state_is_of_one_chain_state_when_a_transaction_of_ours_lands_during_its_read() {
    let ctx = venue_ctx().await;
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    // The WSOL Token row and the orders row's in-orders WSOL, raw, and WSOL's
    // (total, locked, free): the ask resting, and the ask canceled.
    let resting = ((1_000_000_000, 150_000_000), (1.15, 0.15, 1.0));
    let canceled = ((1_150_000_000, 0), (1.15, 0.0, 1.15));
    let accounts = |(token, in_orders): (i64, i64)| {
        vec![
            (
                primary.clone(),
                client_primary_bytes(&[token_row(WSOL_TOKEN_ID, token), spot_orders_row(1)]),
            ),
            (
                infos.clone(),
                infos_with(1, our_row((0, 0), (in_orders, 0))),
            ),
        ]
    };
    for (case, before, after) in [
        ("cancel", resting, canceled),
        ("placement", canceled, resting),
    ] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        for (account, bytes) in accounts(before.0) {
            rpc.set_account(&account, &[200], bytes);
        }
        rpc.land_after_reads_of(&primary, vec![accounts(after.0)]);
        let (mut client, mut rx, _cache) = test_client(rpc.clone());
        client.connect().await.expect(case);
        let states = account_states(&drain(&mut rx));
        assert_eq!(states.len(), 1, "{case}");
        let wsol = states[0]
            .balances
            .iter()
            .find(|b| b.currency.code.as_str() == "WSOL")
            .expect("a WSOL balance");
        let money = |(total, locked, free): (f64, f64, f64)| {
            let m = |v| Money::new(v, wsol.currency);
            (m(total), m(locked), m(free))
        };
        let got = (wsol.total, wsol.locked, wsol.free);
        assert!(
            [money(before.1), money(after.1)].contains(&got),
            "{case}: WSOL (total, locked, free) = {got:?} is of neither chain state"
        );
    }
}

/// Spec §1.8: a read whose ClientPrimary rows changed between two of its
/// rounds goes again. A transaction of ours lands after the first round
/// and releases the wallet's orders row of instrument 0, its tokens back in
/// the Token row: the second round's ClientPrimary account holds no orders
/// row, and the third round, the ClientPrimary account alone, is the read.
#[tokio::test]
async fn an_account_state_read_whose_rows_changed_between_rounds_settles_at_the_next_round() {
    let ctx = venue_ctx().await;
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[200],
        client_primary_bytes(&[token_row(WSOL_TOKEN_ID, 1_000_000_000), spot_orders_row(1)]),
    );
    rpc.set_account(
        &infos,
        &[200],
        infos_with(1, our_row((0, 0), (150_000_000, 0))),
    );
    rpc.land_after_reads_of(
        &primary,
        vec![vec![
            (
                primary.clone(),
                client_primary_bytes(&[token_row(WSOL_TOKEN_ID, 1_150_000_000)]),
            ),
            (infos.clone(), infos_with(1, SpotClientInfo::zeroed())),
        ]],
    );
    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    // After the directory's token read.
    assert_eq!(
        rpc.multi_calls()[1..],
        [
            vec![primary.clone()],
            vec![primary.clone(), infos],
            vec![primary]
        ]
    );
    let states = account_states(&drain(&mut rx));
    assert_eq!(states.len(), 1);
    // USDC, then WSOL: 1.15, all free.
    assert_balance(&states[0].balances[1], 1.15, 0.0, 1.15);
}

#[tokio::test]
async fn lower_slot_read_is_not_emitted() {
    let primary = venue_ctx().await.client_primary.to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[100, 90],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 1_000_000)]),
    );
    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert_eq!(account_states(&drain(&mut rx)).len(), 1);
    assert_eq!(client.last_read_slot(), 100);

    client.query_account(query()).unwrap();
    eventually(|| client.task_count() == IDLE_TASKS).await;
    assert_eq!(rpc.account_state_calls(), vec![vec![primary.clone()]; 2]);
    assert!(drain(&mut rx).is_empty(), "the slot-90 read is not emitted");
    assert_eq!(client.last_read_slot(), 100);
}

#[tokio::test]
async fn query_account_emits_a_read() {
    let primary = venue_ctx().await.client_primary.to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[300],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 1_000_000)]),
    );
    let (mut client, mut rx, _cache) = test_client(rpc.clone());

    // Not connected: no read.
    client.query_account(query()).unwrap();
    assert_eq!(client.task_count(), 0);
    assert_eq!(rpc.total_calls(), 0);

    client.connect().await.expect("connect");
    assert_eq!(account_states(&drain(&mut rx)).len(), 1);
    client.query_account(query()).unwrap();
    let event = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("a read within 2 s")
        .expect("open channel");
    assert!(matches!(event, ExecutionEvent::Account(_)), "{event:?}");
}

#[tokio::test(start_paused = true)]
async fn interval_read_emits_every_30_s() {
    assert_eq!(ACCOUNT_STATE_INTERVAL_SECS, 30);
    let primary = venue_ctx().await.client_primary.to_string();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[400],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 1_000_000)]),
    );
    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert_eq!(account_states(&drain(&mut rx)).len(), 1);

    let period = Duration::from_secs(ACCOUNT_STATE_INTERVAL_SECS);
    for _ in 0..2 {
        assert!(
            tokio::time::timeout(period - Duration::from_secs(1), rx.recv())
                .await
                .is_err(),
            "no read before the period"
        );
        let event = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("a read at the period")
            .expect("open channel");
        assert!(matches!(event, ExecutionEvent::Account(_)), "{event:?}");
    }
    assert_eq!(rpc.account_state_calls(), vec![vec![primary]; 3]);
}

#[tokio::test]
async fn start_is_sync_and_stop_dispose_are_idempotent() {
    let (mut client, _rx, _cache) = test_client(Arc::new(ScriptedRpc::mainnet()));
    client.start().unwrap();
    client.stop().unwrap();
    client.stop().unwrap();
    client.dispose().unwrap();

    client.start().unwrap();
    client.connect().await.expect("connect");
    assert!(client.is_connected());
    assert_eq!(client.task_count(), IDLE_TASKS);
    client.stop().unwrap();
    assert!(!client.is_connected());
    assert_eq!(client.task_count(), 0);
    client.stop().unwrap();
    client.dispose().unwrap();
    client.dispose().unwrap();
    assert_eq!(client.task_count(), 0);

    // A disconnect, then a reconnect re-arms the account task.
    client.start().unwrap();
    client.connect().await.expect("reconnect");
    assert_eq!(client.task_count(), IDLE_TASKS);
    client.disconnect().await.unwrap();
    client.disconnect().await.unwrap();
    assert!(!client.is_connected());
    assert_eq!(client.task_count(), 0);
    client.connect().await.expect("reconnect");
    assert!(client.is_connected());
    assert_eq!(client.task_count(), IDLE_TASKS);
}

#[tokio::test]
async fn account_task_is_tracked_and_dispose_empties_registry() {
    let (mut client, _rx, _cache) = test_client(Arc::new(ScriptedRpc::mainnet()));
    client.connect().await.expect("connect");
    assert_eq!(client.task_count(), IDLE_TASKS);
    let handles = client.task_abort_handles();
    assert_eq!(handles.len(), IDLE_TASKS);
    assert!(!handles[0].is_finished());

    client.dispose().unwrap();
    assert_eq!(client.task_count(), 0);
    assert!(!client.is_connected());
    eventually(|| handles.iter().all(AbortHandle::is_finished)).await;
}

#[tokio::test]
async fn client_debug_never_shows_key_bytes() {
    let key = signing_key();
    let seed = key.to_bytes();
    let secrets = [
        format!("{seed:?}"),
        "7, 7, 7".to_string(),
        hex::encode(seed),
        bs58::encode(seed).into_string(),
        bs58::encode(key.to_keypair_bytes()).into_string(),
        base64::engine::general_purpose::STANDARD.encode(seed),
    ];
    let (mut client, _rx, _cache) = test_client(Arc::new(ScriptedRpc::mainnet()));
    let before = format!("{client:?}");
    client.connect().await.expect("connect");
    let after = format!("{client:?}");
    assert!(after.contains(&signer_pubkey(&key).to_string()), "{after}");
    for shown in [&before, &after] {
        assert!(shown.contains("DERIVERSE-001"), "{shown}");
        for secret in &secrets {
            assert!(!shown.contains(secret.as_str()), "{shown}");
        }
    }
}

// ── Client: submit_order, submit_order_list (spec §1.4, §1.9) ──

fn exec_client_id() -> NtClientId {
    NtClientId::from("DERIVERSE")
}

fn strategy_id() -> StrategyId {
    StrategyId::from("S-001")
}

/// Instrument 0's NT id, as `connect` builds it.
async fn spot_id() -> InstrumentId {
    let ctx = venue_ctx().await;
    instrument_from_meta(&ctx.dir.instruments[&0], &ctx.dir, UnixNanos::default())
        .expect("spot instrument")
        .0
}

/// A started, connected client over `rpc`. No ClientPrimary account is
/// scripted unless the caller set one, so connect emits no `AccountState`.
async fn connected(
    rpc: Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let (mut client, mut rx, cache) = test_client(rpc);
    client.connect().await.expect("connect");
    drain(&mut rx);
    (client, rx, cache)
}

struct Flags {
    post_only: bool,
    reduce_only: bool,
    quote_quantity: bool,
}

const NO_FLAGS: Flags = Flags {
    post_only: false,
    reduce_only: false,
    quote_quantity: false,
};

const PX: &str = "76.720000000";

fn qty() -> Quantity {
    Quantity::from("0.100000000")
}

fn limit(
    id: &str,
    instrument_id: InstrumentId,
    side: OrderSide,
    qty: Quantity,
    tif: TimeInForce,
    f: Flags,
) -> OrderAny {
    limit_at(id, instrument_id, side, qty, Price::from(PX), tif, f)
}

fn limit_at(
    id: &str,
    instrument_id: InstrumentId,
    side: OrderSide,
    qty: Quantity,
    price: Price,
    tif: TimeInForce,
    f: Flags,
) -> OrderAny {
    // 2100-01-01: GTD needs an expiry.
    let expire_time = (tif == TimeInForce::Gtd).then(|| UnixNanos::from(4_102_444_800_000_000_000));
    OrderAny::Limit(LimitOrder::new(
        trader_id(),
        strategy_id(),
        instrument_id,
        ClientOrderId::from(id),
        side,
        qty,
        price,
        tif,
        expire_time,
        f.post_only,
        f.reduce_only,
        f.quote_quantity,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
    ))
}

fn market(
    id: &str,
    instrument_id: InstrumentId,
    side: OrderSide,
    qty: Quantity,
    tif: TimeInForce,
) -> OrderAny {
    OrderAny::Market(MarketOrder::new(
        trader_id(),
        strategy_id(),
        instrument_id,
        ClientOrderId::from(id),
        side,
        qty,
        tif,
        UUID4::new(),
        UnixNanos::default(),
        false,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    ))
}

fn stop_market(id: &str, instrument_id: InstrumentId) -> OrderAny {
    OrderAny::StopMarket(StopMarketOrder::new(
        trader_id(),
        strategy_id(),
        instrument_id,
        ClientOrderId::from(id),
        OrderSide::Buy,
        qty(),
        Price::from("80.000000000"),
        TriggerType::Default,
        TimeInForce::Ioc,
        None,
        false,
        false,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
    ))
}

fn perp_instrument(id: InstrumentId) -> InstrumentAny {
    InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(id)
            .raw_symbol(Symbol::from("SOL-PERP"))
            .base_currency(Currency::SOL())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(9)
            .size_precision(9)
            .price_increment(Price::from("0.000000001"))
            .size_increment(Quantity::from("0.000000001"))
            .ts_event(UnixNanos::default())
            .ts_init(UnixNanos::default())
            .build()
            .expect("perp instrument"),
    )
}

/// Cache `order`, then submit it.
fn submit(client: &DeriverseExecutionClient, cache: &Rc<RefCell<Cache>>, order: &OrderAny) {
    cache
        .borrow_mut()
        .add_order(order.clone(), None, Some(exec_client_id()), false)
        .expect("cache order");
    client
        .submit_order(SubmitOrder::from_order(
            order,
            trader_id(),
            Some(exec_client_id()),
            None,
            UUID4::new(),
            UnixNanos::default(),
        ))
        .expect("submit_order is Ok");
}

/// The order events of `rx`: waits (2 s at most) for `n`, then takes any
/// already queued after them.
async fn order_events(rx: &mut UnboundedReceiver<ExecutionEvent>, n: usize) -> Vec<OrderEventAny> {
    let mut v = Vec::new();
    while v.len() < n {
        let e = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{n} order events within 2 s, got {v:?}"))
            .expect("open channel");
        if let ExecutionEvent::Order(o) = e {
            v.push(o);
        }
    }
    v.extend(drained_orders(rx));
    v
}

/// `events` is exactly `[Submitted, Rejected(due_post_only = false)]` of
/// `cid`; the reject reason.
fn rejected_reason(events: &[OrderEventAny], cid: ClientOrderId) -> String {
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        matches!(&events[0], OrderEventAny::Submitted(s) if s.client_order_id == cid),
        "{events:?}"
    );
    let OrderEventAny::Rejected(r) = &events[1] else {
        panic!("expected Rejected, got {events:?}");
    };
    assert_eq!((r.client_order_id, r.due_post_only), (cid, false));
    r.reason.to_string()
}

/// `events` is exactly `[Denied]` of `cid`, with no `Submitted`; the reason.
fn denied_reason(events: &[OrderEventAny], cid: ClientOrderId) -> String {
    let [OrderEventAny::Denied(d)] = events else {
        panic!("expected one Denied and nothing else, got {events:?}");
    };
    assert_eq!(d.client_order_id, cid);
    d.reason.to_string()
}

fn assert_nothing_sent(rpc: &ScriptedRpc) {
    assert_eq!(
        (
            rpc.calls(Method::GetLatestBlockhash),
            rpc.calls(Method::SendTransaction)
        ),
        (0, 0)
    );
}

/// The instrument-0 book reads (`get_account_info` of its account).
fn book_reads(rpc: &ScriptedRpc) -> Vec<Option<(u64, u64)>> {
    let instr = instr0_pubkey();
    rpc.account_calls()
        .into_iter()
        .filter(|(p, _)| *p == instr)
        .map(|(_, s)| s)
        .collect()
}

/// The `NewSpotOrderData` of the one sent transaction, once it is sent.
async fn the_sent_order(rpc: &ScriptedRpc) -> drv_models::instruction_data::NewSpotOrderData {
    eventually(|| !rpc.sent().is_empty()).await;
    let sent = rpc.sent();
    assert_eq!(sent.len(), 1);
    sent_new_spot_order(&sent[0])
}

#[tokio::test]
async fn every_local_refusal_is_denied_never_submitted_nothing_sent() {
    let spot = spot_id().await;
    let perp = InstrumentId::from("SOL-PERP.DERIVERSE");
    let unknown = InstrumentId::from("BONK-USDC.DERIVERSE");
    let (buy, ioc) = (OrderSide::Buy, TimeInForce::Ioc);
    let flag = |id: &str, side, flags| limit(id, spot, side, qty(), ioc, flags);
    // The reason is an `OrderDeniedReason` code, then its detail.
    let rows = [
        (
            limit("O-FOK", spot, buy, qty(), TimeInForce::Fok, NO_FLAGS),
            "UNSUPPORTED_TIME_IN_FORCE: FOK",
        ),
        (
            limit("O-GTD", spot, buy, qty(), TimeInForce::Gtd, NO_FLAGS),
            "UNSUPPORTED_TIME_IN_FORCE: GTD",
        ),
        (
            market("O-MFOK", spot, buy, qty(), TimeInForce::Fok),
            "UNSUPPORTED_TIME_IN_FORCE: FOK",
        ),
        (
            stop_market("O-STOP", spot),
            "UNSUPPORTED_ORDER_TYPE: STOP_MARKET",
        ),
        (
            flag(
                "O-QUOTE",
                buy,
                Flags {
                    quote_quantity: true,
                    ..NO_FLAGS
                },
            ),
            "UNSUPPORTED_QUOTE_QUANTITY",
        ),
        (
            flag(
                "O-POST",
                buy,
                Flags {
                    post_only: true,
                    ..NO_FLAGS
                },
            ),
            "UNSUPPORTED_POST_ONLY",
        ),
        (
            flag(
                "O-REDUCE",
                OrderSide::Sell,
                Flags {
                    reduce_only: true,
                    ..NO_FLAGS
                },
            ),
            "UNSUPPORTED_REDUCE_ONLY",
        ),
        (
            limit("O-PERP", perp, buy, qty(), ioc, NO_FLAGS),
            "VALIDATION_FAILED: not a spot instrument",
        ),
        (
            limit("O-UNKNOWN", unknown, buy, qty(), ioc, NO_FLAGS),
            "INSTRUMENT_NOT_FOUND: BONK-USDC.DERIVERSE",
        ),
    ];

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    cache
        .borrow_mut()
        .add_instrument(perp_instrument(perp))
        .expect("perp instrument");
    let reads = rpc.account_calls().len();
    for (order, reason) in &rows {
        submit(&client, &cache, order);
        let events = order_events(&mut rx, 1).await;
        assert_eq!(
            denied_reason(&events, order.client_order_id()),
            *reason,
            "{}",
            order.client_order_id()
        );
    }
    assert_eq!(client.in_flight(), 0);
    assert_eq!(client.task_count(), IDLE_TASKS, "the two intervals only");

    // Not connected.
    let (offline, mut rx, cache) = test_client(rpc.clone());
    let order = limit("O-OFFLINE", spot, buy, qty(), ioc, NO_FLAGS);
    submit(&offline, &cache, &order);
    assert_eq!(
        denied_reason(&order_events(&mut rx, 1).await, order.client_order_id()),
        "SUBMIT_FAILED: not connected"
    );
    assert_eq!((offline.in_flight(), offline.task_count()), (0, 0));

    assert_nothing_sent(&rpc);
    assert_eq!(rpc.account_calls().len(), reads, "no RPC read either");
}

#[tokio::test]
async fn submit_order_list_denies_each_order_nothing_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let reads = rpc.account_calls().len();
    let orders = [
        limit(
            "L-1",
            spot,
            OrderSide::Buy,
            qty(),
            TimeInForce::Ioc,
            NO_FLAGS,
        ),
        market("L-2", spot, OrderSide::Sell, qty(), TimeInForce::Ioc),
    ];
    for order in &orders {
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(exec_client_id()), false)
            .expect("cache order");
    }
    let list = OrderList::new(
        OrderListId::from("OL-1"),
        spot,
        strategy_id(),
        orders.iter().map(Order::client_order_id).collect(),
        UnixNanos::default(),
    );
    client
        .submit_order_list(SubmitOrderList::new(
            trader_id(),
            Some(exec_client_id()),
            strategy_id(),
            list,
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .expect("submit_order_list is Ok");

    let events = order_events(&mut rx, 2).await;
    assert_eq!(events.len(), 2, "{events:?}");
    for (one, order) in events.chunks(1).zip(&orders) {
        assert_eq!(
            denied_reason(one, order.client_order_id()),
            "UNSUPPORTED_ORDER_LIST: one order per transaction"
        );
    }
    assert_nothing_sent(&rpc);
    assert_eq!(rpc.account_calls().len(), reads);
    assert_eq!((client.in_flight(), client.task_count()), (0, IDLE_TASKS));
}

#[tokio::test]
async fn sub_precision_qty_denied_before_any_rpc() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet_6dp());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let reads = rpc.account_calls().len();
    // 4e-7 at 6 asset decimals is 0.4 raw: rounds to 0 (Invariant 13).
    let q = Quantity::new(4e-7, 7);
    for order in [
        limit(
            "O-LIMIT",
            spot,
            OrderSide::Buy,
            q,
            TimeInForce::Ioc,
            NO_FLAGS,
        ),
        market("O-MARKET", spot, OrderSide::Buy, q, TimeInForce::Ioc),
    ] {
        submit(&client, &cache, &order);
        assert_eq!(
            denied_reason(&order_events(&mut rx, 1).await, order.client_order_id()),
            "VALIDATION_FAILED: quantity rounds to zero at the asset token's decimals"
        );
    }
    assert_nothing_sent(&rpc);
    assert_eq!(rpc.account_calls().len(), reads, "MARKET reads no book");
    assert_eq!(client.in_flight(), 0);
}

/// Spec §1.6 step 1: a client whose config sets `memo_tag` sends one SPL Memo
/// instruction after the venue instruction, its text `MEMO_TEXT`; a client
/// with the default config sends the two compute-budget instructions and
/// the venue's.
#[tokio::test]
async fn a_client_with_memo_tag_sends_the_memo_after_its_order() {
    let spot = spot_id().await;
    let mut sent = Vec::new();
    for memo_tag in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let config = DeriverseExecClientConfig {
            memo_tag,
            ..Default::default()
        };
        let (mut client, mut rx, cache) = test_client_with(rpc.clone(), config);
        client.connect().await.expect("connect");
        drain(&mut rx);
        let order = limit(
            "O-MEMO",
            spot,
            OrderSide::Buy,
            qty(),
            TimeInForce::Ioc,
            NO_FLAGS,
        );
        submit(&client, &cache, &order);
        eventually(|| !rpc.sent().is_empty()).await;
        sent.push(sent_instructions(&rpc.sent()[0]));
        client.stop().expect("stop");
    }
    let venue = Pubkey::from_str(PROGRAM_ID).unwrap();
    let (plain, tagged) = (&sent[0], &sent[1]);
    assert_eq!(plain.len(), 3);
    assert_eq!(plain[2].0, venue);
    assert_eq!(tagged.len(), 4);
    assert_eq!(tagged[..3], plain[..]);
    assert_eq!(
        tagged[3],
        (
            Pubkey::from_str(MEMO_PROGRAM_ID).unwrap(),
            0,
            MEMO_TEXT.as_bytes().to_vec()
        )
    );
}

#[tokio::test]
async fn half_raw_unit_rounds_up_and_is_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet_6dp());
    let (client, _rx, cache) = connected(rpc.clone()).await;
    capture_logs();
    // 5e-7 at 6 asset decimals is 0.5 raw: rounds to 1.
    let order = limit(
        "O-HALF",
        spot,
        OrderSide::Buy,
        Quantity::new(5e-7, 7),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    let d = the_sent_order(&rpc).await;
    assert_eq!(
        (d.tag, d.ioc, d.order_type, d.side, d.instr_id.0),
        (12, 1, 0, 0, 0)
    );
    assert_eq!(
        (d.price, d.amount.value, d.edge_price),
        (76_720_000_000, 1, 0)
    );

    // The line the live rungs record, logged before the send.
    let signature = tx_signature(&rpc.sent()[0]);
    let line = format!(
        "deriverse tx: client_order_id=O-HALF signature={signature} lvbh={BLOCKHASH_LVBH} \
         blockhash={} context_slot={BLOCKHASH_SLOT}",
        blockhash()
    );
    assert!(
        captured_logs()
            .iter()
            .any(|(level, msg)| *level == log::Level::Info && *msg == line),
        "{line}"
    );
}

#[tokio::test]
async fn market_one_sided_book_is_no_quote_nothing_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    // A BUY needs an ask, a SELL a bid.
    for (id, side, bid, ask) in [
        ("O-BUY", OrderSide::Buy, 76_700_000_000, 0),
        ("O-SELL", OrderSide::Sell, 0, 76_800_000_000),
    ] {
        rpc.set_account(&instr0_pubkey(), &[500], instr_snapshot_with_tob(bid, ask));
        let order = market(id, spot, side, qty(), TimeInForce::Ioc);
        submit(&client, &cache, &order);
        assert_eq!(
            rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id()),
            DERIVERSE_NO_QUOTE
        );
    }
    let slice = Some((0, INSTR_SNAPSHOT_LEN as u64));
    assert_eq!(book_reads(&rpc), [slice, slice]);
    assert_nothing_sent(&rpc);
    assert_eq!(client.in_flight(), 0);
}

#[tokio::test]
async fn market_tob_read_failure_is_submit_error_nothing_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let prefix = format!("{DERIVERSE_SUBMIT_ERROR}: ");

    // The read fails.
    rpc.set_account_info_failure(&instr0_pubkey(), true);
    let order = market("O-READ", spot, OrderSide::Buy, qty(), TimeInForce::Ioc);
    submit(&client, &cache, &order);
    let reason = rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id());
    assert!(reason.starts_with(&prefix), "{reason}");
    assert!(
        reason.contains("scripted getAccountInfo failure"),
        "{reason}"
    );

    // The account does not decode as an instrument.
    rpc.set_account_info_failure(&instr0_pubkey(), false);
    rpc.set_account(&instr0_pubkey(), &[500], vec![0u8; INSTR_SNAPSHOT_LEN]);
    let order = market("O-DECODE", spot, OrderSide::Buy, qty(), TimeInForce::Ioc);
    submit(&client, &cache, &order);
    let reason = rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id());
    assert!(reason.starts_with(&prefix), "{reason}");

    assert_eq!(book_reads(&rpc).len(), 2);
    assert_nothing_sent(&rpc);
    assert_eq!(client.in_flight(), 0);
}

const BID: i64 = 76_717_442_637;
const ASK: i64 = 76_720_000_001;

#[tokio::test]
async fn market_buy_sends_p_mkt_as_ioc_limit_edge_zero() {
    let bps = DeriverseExecClientConfig::default().market_slippage_bps;
    assert_eq!(bps, 50);
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(&instr0_pubkey(), &[500], instr_snapshot_with_tob(BID, ASK));
    let (client, _rx, cache) = connected(rpc.clone()).await;
    let order = market(
        "O-MKT",
        spot,
        OrderSide::Buy,
        Quantity::from("0.064514173"),
        TimeInForce::Ioc,
    );
    submit(&client, &cache, &order);
    let d = the_sent_order(&rpc).await;

    // ⌈ask·(10 000 + b) / 10 000⌉ = −⌊−ask·(10 000 + b) / 10 000⌋.
    let p_mkt = -(-(i128::from(ASK) * (10_000 + i128::from(bps)))).div_euclid(10_000);
    assert_eq!(p_mkt, 77_103_600_002);
    assert_eq!(i128::from(d.price), p_mkt);
    assert_eq!((d.ioc, d.order_type, d.edge_price, d.side), (1, 0, 0, 0));
    assert_eq!(d.amount.value, 64_514_173);
    assert_eq!(book_reads(&rpc), [Some((0, INSTR_SNAPSHOT_LEN as u64))]);
}

#[tokio::test]
async fn market_gtc_is_sent_as_ioc() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(&instr0_pubkey(), &[500], instr_snapshot_with_tob(BID, ASK));
    let (client, _rx, cache) = connected(rpc.clone()).await;
    let order = market("O-GTC", spot, OrderSide::Sell, qty(), TimeInForce::Gtc);
    submit(&client, &cache, &order);
    let d = the_sent_order(&rpc).await;

    // ⌊bid·(10 000 − 50) / 10 000⌋.
    assert_eq!(
        i128::from(d.price),
        (i128::from(BID) * 9_950).div_euclid(10_000)
    );
    assert_eq!(d.price, 76_333_855_423);
    assert_eq!((d.ioc, d.order_type, d.edge_price, d.side), (1, 0, 0, 1));
    assert_eq!(d.amount.value, 100_000_000);
}

#[tokio::test]
async fn blockhash_failure_is_submit_error_no_ledger_entry() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.fail_blockhash();
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = limit(
        "O-HASH",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    let reason = rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id());
    assert!(
        reason.starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: ")),
        "{reason}"
    );
    assert!(
        reason.contains("scripted getLatestBlockhash failure"),
        "{reason}"
    );
    assert_eq!(client.in_flight(), 0);
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 1);
    assert_eq!(rpc.calls(Method::SendTransaction), 0);
}

/// Spec §1.6 step 3: a `getLatestBlockhash` reply whose
/// `last_valid_block_height` is above its `context.slot` + 150 is a failed
/// read: nothing inserted, nothing sent, and the ledger's block height not
/// raised, so the next order, on a sane reply, is sent.
#[tokio::test]
async fn a_blockhash_reply_above_its_slot_is_a_failed_read_and_the_next_order_is_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let poisoned = BLOCKHASH_SLOT + 151;
    rpc.set_blockhashes(Seq::of([
        (blockhash(), poisoned),
        (blockhash(), BLOCKHASH_LVBH),
    ]));
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let first = ioc_buy("O-POISON", spot, qty());
    submit(&client, &cache, &first);
    assert_eq!(
        rejected_reason(&settled(&client, &mut rx).await, first.client_order_id()),
        format!(
            "{DERIVERSE_SUBMIT_ERROR}: getLatestBlockhash: last valid block height {poisoned} is \
             above context slot {BLOCKHASH_SLOT} + 150"
        )
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 0);
    assert_eq!(client.in_flight(), 0);

    submit(&client, &cache, &ioc_buy("O-SANE", spot, qty()));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Canceled", vid(VID))
        ]
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 1);
}

#[tokio::test(start_paused = true)]
async fn identical_in_flight_order_is_submit_error_nothing_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![pending_script()]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-FIRST", spot, qty()));
    eventually(|| rpc.calls(Method::GetSignatureStatus) == 1).await;
    drain(&mut rx);
    let signature = tx_signature(&rpc.sent()[0]);

    // Same instrument, side, price and quantity: the same signed bytes.
    let second = ioc_buy("O-SECOND", spot, qty());
    submit(&client, &cache, &second);
    assert_eq!(
        rejected_reason(&order_events(&mut rx, 2).await, second.client_order_id()),
        format!("{DERIVERSE_SUBMIT_ERROR}: transaction identical to O-FIRST's ({signature})")
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 1);
    assert_eq!(client.in_flight(), 1, "the first order's entry only");
}

#[tokio::test]
async fn identical_order_after_done_is_submit_error_nothing_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]),
    )]);
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-DONE", spot, qty()));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Canceled", vid(VID))
        ]
    );
    let signature = tx_signature(&rpc.sent()[0]);

    // The node serves the same blockhash: the same signed bytes.
    let second = ioc_buy("O-AGAIN", spot, qty());
    submit(&client, &cache, &second);
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::SendTransaction),
        1,
        "nothing sent for O-AGAIN"
    );
    assert_eq!(
        rejected_reason(&events, second.client_order_id()),
        format!("{DERIVERSE_SUBMIT_ERROR}: transaction identical to O-DONE's ({signature})")
    );

    // The terminal entry is not re-polled.
    let polls = rpc.status_calls(&signature);
    client.disconnect().await.unwrap();
    client.connect().await.expect("reconnect");
    let after = settled(&client, &mut rx).await;
    assert!(after.is_empty(), "{after:?}");
    assert_eq!(rpc.status_calls(&signature), polls);
}

/// Every order is signed against a blockhash read for it. The node here is
/// 120 blocks further on at the second order: the first order's blockhash
/// would have 30 blocks left of its 150.
#[tokio::test]
async fn each_order_is_signed_against_a_blockhash_read_for_it() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let later = bs58::encode([0x6b_u8; 32]).into_string();
    rpc.set_blockhashes(Seq::of([
        (blockhash(), BLOCKHASH_LVBH),
        (later.clone(), BLOCKHASH_LVBH + 120),
    ]));
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-ONE", spot, qty()));
    settled(&client, &mut rx).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-TWO", spot, Quantity::from("0.200000000")),
    );
    settled(&client, &mut rx).await;

    let sent = rpc.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(sent_blockhash(&sent[0]), blockhash());
    assert_eq!(
        sent_blockhash(&sent[1]),
        later,
        "O-TWO is signed against the blockhash read for O-ONE"
    );
}

/// Spec Invariant 11: `O-EXP`'s expiry proof reads a block height past the
/// lvbh of every send here (one scripted blockhash), which prunes `O-DONE`'s
/// terminal entry. `O-AGAIN`, the same order on the same blockhash, signs
/// `O-DONE`'s bytes: refused before any send, as expired.
#[tokio::test]
async fn an_identical_order_is_refused_unsent_once_an_expiry_proof_passed_its_lvbh() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let done = SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]),
    );
    rpc.set_send_scripts(vec![done, SendScript::expires()]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let done_shape = [
        ("Submitted", None),
        ("Accepted", vid(VID)),
        ("Canceled", vid(VID)),
    ];
    submit(&client, &cache, &ioc_buy("O-DONE", spot, qty()));
    assert_eq!(shape(&settled(&client, &mut rx).await), done_shape);
    // Distinct quantity: identical orders sign identical transactions.
    submit(
        &client,
        &cache,
        &ioc_buy("O-EXP", spot, Quantity::from("0.200000000")),
    );
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Submitted", None), ("Canceled", None)]
    );

    let again = ioc_buy("O-AGAIN", spot, qty());
    submit(&client, &cache, &again);
    let signature = tx_signature(&rpc.sent()[0]);
    assert_eq!(
        rejected_reason(&settled(&client, &mut rx).await, again.client_order_id()),
        format!(
            "{DERIVERSE_SUBMIT_ERROR}: blockhash expired: its last valid block height \
             {BLOCKHASH_LVBH} is below block height {}, already read ({signature})",
            BLOCKHASH_LVBH + 1
        )
    );
    assert_eq!(rpc.sent().len(), 2, "nothing sent for O-AGAIN");
}

/// Spec Invariant 11: the ledger admits a signature at most once. `O-DONE` lands; the
/// blockhash read for `O-NEXT` shows a block height past `O-DONE`'s
/// `last_valid_block_height`, which prunes its terminal entry; then the
/// endpoint serves `O-DONE`'s blockhash again, and `O-AGAIN`, the same order,
/// signs `O-DONE`'s bytes. They are refused before any send: a node would
/// answer them `BlockhashNotFound`, and the searched status read would find
/// `O-DONE`'s landing under their signature.
#[tokio::test(start_paused = true)]
async fn the_same_bytes_on_a_blockhash_a_height_read_passed_are_refused_unsent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let next = bs58::encode([0x6b_u8; 32]).into_string();
    rpc.set_blockhashes(Seq::of([
        (blockhash(), BLOCKHASH_LVBH),
        (next, BLOCKHASH_LVBH + 151),
        (blockhash(), BLOCKHASH_LVBH),
    ]));
    let done_logs = program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]);
    // A node's answers to `O-DONE`'s bytes sent again: the cache read has
    // nothing, the height is past their lvbh, and the ledger read finds the
    // landing.
    let mut again = SendScript::confirmed(TX_SLOT, done_logs.clone());
    again.status = Seq::of([None]);
    again.epoch = Seq::of([(SLOT_A, BLOCKHASH_LVBH + 1)]);
    again.searched = Seq::of([(SLOT_A + 1, Some(confirmed_status(TX_SLOT, None)))]);
    rpc.set_send_scripts(vec![
        SendScript::confirmed(TX_SLOT, done_logs),
        SendScript::confirmed_err(TX_SLOT + 5, vec![], Some(instruction_error(2, 131))),
        again,
    ]);
    rpc.push_send(Ok(()));
    rpc.push_send(Ok(()));
    rpc.push_send(Err(blockhash_not_found()));
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-DONE", spot, qty()));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Canceled", vid(VID))
        ]
    );
    let done = tx_signature(&rpc.sent()[0]);
    submit(
        &client,
        &cache,
        &ioc_buy("O-NEXT", spot, Quantity::from("0.200000000")),
    );
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Submitted", None), ("Rejected", None)]
    );

    let again = ioc_buy("O-AGAIN", spot, qty());
    submit(&client, &cache, &again);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        rejected_reason(&events, again.client_order_id()),
        format!(
            "{DERIVERSE_SUBMIT_ERROR}: blockhash expired: its last valid block height \
             {BLOCKHASH_LVBH} is below block height {}, already read ({done})",
            BLOCKHASH_LVBH + 1
        )
    );
    assert_eq!(rpc.sent().len(), 2, "nothing sent for O-AGAIN");
    assert_eq!(rpc.calls(Method::ResendTransaction), 0);
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        3,
        "one read, no retry"
    );
}

// ── The blockhash cache (spec §1.6 step 3) ──

/// The `blockhash_refresh_ms` of the blockhash-cache tests: the most a
/// config takes.
const REFRESH_MS: u64 = BLOCKHASH_REFRESH_MS_MAX;

/// The tasks of a connected client with a blockhash refresh and nothing in
/// flight: the two intervals and the refresh.
const IDLE_TASKS_REFRESHING: usize = IDLE_TASKS + 1;

/// A blockhash other than the scripted one: base58 of 32 × `byte`.
fn other_blockhash(byte: u8) -> String {
    bs58::encode([byte; 32]).into_string()
}

/// A started client over `rpc` with `blockhash_refresh_ms` = [`REFRESH_MS`],
/// connected, its refresh's first read answered.
async fn connected_refreshing(
    rpc: Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    connected_refreshing_every(rpc, REFRESH_MS).await
}

/// [`connected_refreshing`] at `blockhash_refresh_ms` = `ms`.
async fn connected_refreshing_every(
    rpc: Arc<ScriptedRpc>,
    ms: u64,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let config = DeriverseExecClientConfig {
        blockhash_refresh_ms: ms,
        ..Default::default()
    };
    let (mut client, mut rx, cache) = test_client_with(rpc.clone(), config);
    client.connect().await.expect("connect");
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == 1).await;
    drain(&mut rx);
    (client, rx, cache)
}

/// [`settled`] for a client with a blockhash refresh.
async fn settled_refreshing(
    client: &DeriverseExecutionClient,
    rx: &mut UnboundedReceiver<ExecutionEvent>,
) -> Vec<OrderEventAny> {
    eventually(|| client.task_count() == IDLE_TASKS_REFRESHING).await;
    drained_orders(rx)
}

/// The lines of the blockhash refresh captured on this thread.
fn refresh_lines() -> Vec<(log::Level, String)> {
    captured_logs()
        .into_iter()
        .filter(|(_, line)| line.contains("blockhash refresh"))
        .collect()
}

/// The `warn` line of a refresh that fails with `e` after one that did not.
fn refresh_warn(e: &str) -> (log::Level, String) {
    (
        log::Level::Warn,
        format!(
            "deriverse: blockhash refresh failed ({e}): the cached read is kept; until one is \
             answered, failures are logged at debug"
        ),
    )
}

// [log:wall-clock-under-paused-time] The tests below run on tokio's paused clock, and a cached
// read's age is also counted on the real wall clock. In each test below that asserts a count of
// blockhash reads with `blockhash_refresh_ms` above 0, a real stall of 5 s or more, or a real wall
// clock stepped back, between a cached read's request and a send makes that read old: the send
// makes a read of its own, and the count is one higher. Those tests:
// inside_the_max_age_a_transaction_is_signed_against_the_cached_read_with_no_read_of_its_own,
// past_the_max_age_a_transaction_gets_a_read_of_its_own_which_becomes_the_cached_read,
// an_identical_transaction_on_the_cached_blockhash_gets_a_read_and_is_sent_only_on_another,
// an_identical_transaction_after_the_first_expired_and_was_pruned_gets_a_read_too,
// a_cached_read_the_ledger_knows_to_be_expired_signs_no_transaction,
// a_failed_blockhash_refresh_leaves_the_cached_read_and_a_run_of_them_warns_once,
// a_refreshed_reply_that_is_no_blockhash_read_is_not_cached,
// a_read_at_a_lower_slot_does_not_replace_a_young_cached_read,
// a_read_at_a_lower_slot_replaces_a_cached_read_past_the_max_age. Window: release 0.5.0.

/// Spec §1.6 step 3: at `blockhash_refresh_ms` = 0 each transaction is
/// signed against a read made for it, and the client makes no other read.
#[tokio::test(start_paused = true)]
async fn at_a_blockhash_refresh_of_0_each_transaction_makes_one_blockhash_read() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    assert_eq!(client.task_count(), IDLE_TASKS, "no refresh");
    // Distinct quantities: identical orders sign identical transactions.
    for (n, (id, q)) in [
        ("O-ONE", "0.100000000"),
        ("O-TWO", "0.200000000"),
        ("O-THREE", "0.300000000"),
    ]
    .into_iter()
    .enumerate()
    {
        submit(&client, &cache, &ioc_buy(id, spot, Quantity::from(q)));
        settled(&client, &mut rx).await;
        assert_eq!(rpc.calls(Method::GetLatestBlockhash), n as u64 + 1, "{id}");
    }
    assert_eq!(rpc.sent().len(), 3);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 3);
}

/// Spec §1.6 step 3: while the cached read is younger than
/// `BLOCKHASH_REUSE_MAX_AGE_MS`, a transaction is signed against it with no
/// read of its own, and its ledger entry carries its
/// `last_valid_block_height`. Every read after the first answers another
/// blockhash 1 000 blocks lower: a read made for a transaction would sign it
/// against that one.
#[tokio::test(start_paused = true)]
async fn inside_the_max_age_a_transaction_is_signed_against_the_cached_read_with_no_read_of_its_own(
) {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let high = BLOCKHASH_LVBH + 1_000;
    let later = other_blockhash(0x6b);
    rpc.set_blockhashes(Seq::of([
        (blockhash(), high),
        (later.clone(), BLOCKHASH_LVBH),
    ]));
    let (client, mut rx, cache) = connected_refreshing(rpc.clone()).await;
    capture_logs();
    submit(&client, &cache, &ioc_buy("O-ONE", spot, qty()));
    settled_refreshing(&client, &mut rx).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-TWO", spot, Quantity::from("0.200000000")),
    );
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        1,
        "the refresh's read only"
    );
    let sent = rpc.sent();
    assert_eq!(sent.len(), 2);
    assert!(sent.iter().all(|tx| sent_blockhash(tx) == blockhash()));
    let line = format!(
        "deriverse tx: client_order_id=O-ONE signature={} lvbh={high} blockhash={} \
         context_slot={BLOCKHASH_SLOT}",
        tx_signature(&sent[0]),
        blockhash()
    );
    assert!(
        captured_logs()
            .iter()
            .any(|(level, msg)| *level == log::Level::Info && *msg == line),
        "{line}"
    );

    // The refresh's second read is cached. Its lvbh, BLOCKHASH_LVBH, is
    // below the ledger's block height, `high` − 150, which the two entries'
    // `high` set: the next transaction gets a read of its own, which answers
    // the same blockhash, and is refused before its send.
    tokio::time::sleep(Duration::from_millis(REFRESH_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 2);
    let third = ioc_buy("O-THREE", spot, Quantity::from("0.300000000"));
    submit(&client, &cache, &third);
    let reason = rejected_reason(
        &settled_refreshing(&client, &mut rx).await,
        third.client_order_id(),
    );
    assert!(
        reason.starts_with(&format!(
            "{DERIVERSE_SUBMIT_ERROR}: blockhash expired: its last valid block height \
             {BLOCKHASH_LVBH} is below block height {}, already read (",
            high - 150
        )),
        "{reason}"
    );
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        3,
        "a read of its own"
    );
    assert_eq!(rpc.sent().len(), 2);
}

/// Spec §1.6 step 3: a cached read `BLOCKHASH_REUSE_MAX_AGE_MS` old signs
/// nothing. The next transaction gets a read of its own, which becomes the
/// cached read: the one after it is signed against that read with no read
/// of its own.
#[tokio::test(start_paused = true)]
async fn past_the_max_age_a_transaction_gets_a_read_of_its_own_which_becomes_the_cached_read() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let later = other_blockhash(0x6b);
    rpc.set_blockhashes(Seq::of([
        (blockhash(), BLOCKHASH_LVBH),
        (later.clone(), BLOCKHASH_LVBH + 10),
    ]));
    let (client, mut rx, cache) = connected_refreshing(rpc.clone()).await;
    // The refresh's next two reads fail: the first read ages past the max
    // age.
    rpc.fail_blockhash();
    tokio::time::sleep(Duration::from_millis(BLOCKHASH_REUSE_MAX_AGE_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 3);
    rpc.restore_blockhash();
    submit(&client, &cache, &ioc_buy("O-OWN", spot, qty()));
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        4,
        "a read of its own"
    );
    submit(
        &client,
        &cache,
        &ioc_buy("O-NEXT", spot, Quantity::from("0.200000000")),
    );
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        4,
        "none: O-OWN's read is cached"
    );
    let sent: Vec<String> = rpc.sent().iter().map(|tx| sent_blockhash(tx)).collect();
    assert_eq!(sent, [later.clone(), later]);
}

/// What [`second_after`] saw.
struct Identical {
    /// `O-FIRST`'s order events before `O-SECOND`'s submit.
    first_events: Vec<OrderEventAny>,
    /// `O-FIRST`'s signature.
    first: String,
    /// `O-SECOND`'s order events.
    second_events: Vec<OrderEventAny>,
    sent: Vec<String>,
    /// `getLatestBlockhash` reads.
    reads: u64,
}

/// Two identical orders: [`second_after`] at the first's quantity.
async fn identical_after(first: SendScript, read_for_second: (String, u64)) -> Identical {
    // Same instrument, side, price and quantity: the same instruction.
    second_after(first, read_for_second, qty()).await
}

/// Two orders, `O-FIRST` with confirm script `first`, then `O-SECOND` of
/// `second_qty` once `O-FIRST`'s first poll has read its status, on a client
/// whose refresh's first read is the scripted blockhash; every later read
/// answers `read_for_second`.
async fn second_after(
    first: SendScript,
    read_for_second: (String, u64),
    second_qty: Quantity,
) -> Identical {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_blockhashes(Seq::of([(blockhash(), BLOCKHASH_LVBH), read_for_second]));
    rpc.set_send_scripts(vec![first, SendScript::default()]);
    let (mut client, mut rx, cache) = connected_refreshing(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-FIRST", spot, qty()));
    eventually(|| rpc.calls(Method::GetSignatureStatus) == 1).await;
    let first_events = drained_orders(&mut rx);
    let busy = client.task_count();
    submit(&client, &cache, &ioc_buy("O-SECOND", spot, second_qty));
    eventually(|| client.task_count() == busy).await;
    let seen = Identical {
        first_events,
        first: tx_signature(&rpc.sent()[0]),
        second_events: drained_orders(&mut rx),
        sent: rpc.sent(),
        reads: rpc.calls(Method::GetLatestBlockhash),
    };
    client.stop().expect("stop");
    seen
}

/// `O-SECOND` signed against `later`, a blockhash `O-FIRST` was not signed
/// against, after a read of its own, and sent.
fn assert_sent_on(seen: &Identical, later: &str) {
    assert_eq!(seen.sent.len(), 2);
    assert_eq!(sent_blockhash(&seen.sent[1]), later);
    assert_ne!(tx_signature(&seen.sent[1]), seen.first);
    assert_eq!(seen.reads, 2, "the refresh's and O-SECOND's own");
    assert_eq!(shape(&seen.second_events)[0], ("Submitted", None));
    assert!(
        !shape(&seen.second_events).contains(&("Rejected", None)),
        "{:?}",
        seen.second_events
    );
}

/// `O-SECOND` refused by the ledger before its send, after a read of its
/// own, for `reason`.
fn assert_refused(seen: &Identical, reason: &str) {
    let cid = ClientOrderId::from("O-SECOND");
    assert_eq!(rejected_reason(&seen.second_events, cid), reason);
    assert_eq!(seen.sent.len(), 1, "nothing sent for O-SECOND");
    assert_eq!(seen.reads, 2, "the refresh's and O-SECOND's own");
}

/// Spec §1.6 step 3, Invariant 11: a transaction the ledger would refuse
/// when signed against the cached read, here one identical to a transaction
/// still in flight, gets a read of its own. On another blockhash it is
/// signed against that one and sent; on the same one the ledger refuses it
/// before its send, as identical.
#[tokio::test(start_paused = true)]
async fn an_identical_transaction_on_the_cached_blockhash_gets_a_read_and_is_sent_only_on_another()
{
    let later = other_blockhash(0x6b);
    let seen = identical_after(pending_script(), (later.clone(), BLOCKHASH_LVBH + 10)).await;
    assert_eq!(
        shape(&seen.first_events),
        [("Submitted", None)],
        "in flight"
    );
    assert_sent_on(&seen, &later);

    let seen = identical_after(pending_script(), (blockhash(), BLOCKHASH_LVBH)).await;
    assert_eq!(
        shape(&seen.first_events),
        [("Submitted", None)],
        "in flight"
    );
    let reason = format!(
        "{DERIVERSE_SUBMIT_ERROR}: transaction identical to O-FIRST's ({})",
        seen.first
    );
    assert_refused(&seen, &reason);
}

/// `O-FIRST`'s events when it expired.
const EXPIRED: [(&str, Option<VenueOrderId>); 2] = [("Submitted", None), ("Canceled", None)];

/// Spec §1.6 step 3, Invariant 11: once the first transaction expired, its
/// ledger entry is pruned, and the ledger, shown a block height past the
/// cached read's `last_valid_block_height` by the expiry proof, would refuse
/// a transaction signed against that read: the identical one gets a read of
/// its own. On another blockhash it is signed against that one and sent; on
/// the same one the ledger refuses it before its send, as expired.
#[tokio::test(start_paused = true)]
async fn an_identical_transaction_after_the_first_expired_and_was_pruned_gets_a_read_too() {
    let later = other_blockhash(0x6b);
    let seen = identical_after(SendScript::expires(), (later.clone(), BLOCKHASH_LVBH + 10)).await;
    assert_eq!(shape(&seen.first_events), EXPIRED);
    assert_sent_on(&seen, &later);

    let seen = identical_after(SendScript::expires(), (blockhash(), BLOCKHASH_LVBH)).await;
    assert_eq!(shape(&seen.first_events), EXPIRED);
    let reason = format!(
        "{DERIVERSE_SUBMIT_ERROR}: blockhash expired: its last valid block height \
         {BLOCKHASH_LVBH} is below block height {}, already read ({})",
        BLOCKHASH_LVBH + 1,
        seen.first
    );
    assert_refused(&seen, &reason);
}

/// Spec §1.6 step 3: a cached read whose `last_valid_block_height` the
/// ledger's block height has passed, here by an expiry proof, signs no
/// transaction: one of other bytes gets a read of its own and is sent on
/// it.
#[tokio::test(start_paused = true)]
async fn a_cached_read_the_ledger_knows_to_be_expired_signs_no_transaction() {
    let later = other_blockhash(0x6b);
    let seen = second_after(
        SendScript::expires(),
        (later.clone(), BLOCKHASH_LVBH + 10),
        Quantity::from("0.200000000"),
    )
    .await;
    assert_eq!(shape(&seen.first_events), EXPIRED);
    assert_sent_on(&seen, &later);
}

/// Spec §1.6 step 3: a refresh read that fails is logged at `warn` and
/// leaves the cached read, which still signs. The first failure of a run is
/// logged at `warn`, the next at `debug`, the first answered refresh after
/// them at `info`; the next answered one logs nothing, and the failure
/// after it starts a run: `warn` again.
#[tokio::test(start_paused = true)]
async fn a_failed_blockhash_refresh_leaves_the_cached_read_and_a_run_of_them_warns_once() {
    const EVERY_MS: u64 = 1_000;
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_blockhashes(Seq::of([
        (blockhash(), BLOCKHASH_LVBH),
        (other_blockhash(0x6b), BLOCKHASH_LVBH + 10),
    ]));
    let (client, mut rx, cache) = connected_refreshing_every(rpc.clone(), EVERY_MS).await;
    capture_logs();
    rpc.fail_blockhash();
    tokio::time::sleep(Duration::from_millis(2 * EVERY_MS)).await;
    rpc.restore_blockhash();
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        3,
        "two failures in a row"
    );
    let failure = "scripted getLatestBlockhash failure";
    assert_eq!(
        refresh_lines(),
        [
            refresh_warn(failure),
            (
                log::Level::Debug,
                format!("deriverse: blockhash refresh failed again ({failure})")
            ),
        ]
    );
    submit(&client, &cache, &ioc_buy("O-KEPT", spot, qty()));
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        3,
        "no read of its own"
    );
    assert_eq!(sent_blockhash(&rpc.sent()[0]), blockhash());
    tokio::time::sleep(Duration::from_millis(EVERY_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 4);
    tokio::time::sleep(Duration::from_millis(EVERY_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 5);
    rpc.fail_blockhash();
    tokio::time::sleep(Duration::from_millis(EVERY_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 6);
    assert_eq!(
        refresh_lines()[2..],
        [
            (
                log::Level::Info,
                "deriverse: blockhash refresh is answered again".to_string()
            ),
            refresh_warn(failure),
        ]
    );
}

/// Spec §1.6 step 3: a refreshed reply whose `last_valid_block_height` is
/// above its `context.slot` + 150 is no blockhash read: logged at `warn`,
/// never cached.
#[tokio::test(start_paused = true)]
async fn a_refreshed_reply_that_is_no_blockhash_read_is_not_cached() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let poisoned = BLOCKHASH_SLOT + 151;
    rpc.set_blockhashes(Seq::of([
        (blockhash(), BLOCKHASH_LVBH),
        (other_blockhash(0x6b), poisoned),
    ]));
    let (client, mut rx, cache) = connected_refreshing(rpc.clone()).await;
    capture_logs();
    tokio::time::sleep(Duration::from_millis(REFRESH_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 2);
    assert_eq!(
        refresh_lines(),
        [refresh_warn(&format!(
            "getLatestBlockhash: last valid block height {poisoned} is above context slot \
             {BLOCKHASH_SLOT} + 150"
        ))]
    );
    submit(&client, &cache, &ioc_buy("O-KEPT", spot, qty()));
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        2,
        "no read of its own"
    );
    assert_eq!(sent_blockhash(&rpc.sent()[0]), blockhash());
}

/// Scripted reads for the slot tests: the first, of the scripted blockhash,
/// 10 slots above every later one, of another blockhash.
fn reads_falling_back_a_slot(later: &str) -> Seq<(String, u64, u64)> {
    Seq::of([
        (blockhash(), BLOCKHASH_LVBH, BLOCKHASH_SLOT + 10),
        (later.to_string(), BLOCKHASH_LVBH + 10, BLOCKHASH_SLOT),
    ])
}

/// Spec §1.6 step 3: a read at a lower `context.slot` than a cached read
/// younger than `BLOCKHASH_REUSE_MAX_AGE_MS` does not replace it.
#[tokio::test(start_paused = true)]
async fn a_read_at_a_lower_slot_does_not_replace_a_young_cached_read() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_blockhash_reads(reads_falling_back_a_slot(&other_blockhash(0x6b)));
    let (client, mut rx, cache) = connected_refreshing(rpc.clone()).await;
    tokio::time::sleep(Duration::from_millis(REFRESH_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 2);
    submit(&client, &cache, &ioc_buy("O-ONE", spot, qty()));
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        2,
        "no read of its own"
    );
    assert_eq!(sent_blockhash(&rpc.sent()[0]), blockhash());
}

/// Spec §1.6 step 3: a cached read as old as `BLOCKHASH_REUSE_MAX_AGE_MS`
/// is replaced by a read at a lower `context.slot`.
#[tokio::test(start_paused = true)]
async fn a_read_at_a_lower_slot_replaces_a_cached_read_past_the_max_age() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let later = other_blockhash(0x6b);
    rpc.set_blockhash_reads(reads_falling_back_a_slot(&later));
    let (client, mut rx, cache) = connected_refreshing(rpc.clone()).await;
    tokio::time::sleep(Duration::from_millis(BLOCKHASH_REUSE_MAX_AGE_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 3);
    submit(&client, &cache, &ioc_buy("O-ONE", spot, qty()));
    settled_refreshing(&client, &mut rx).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        3,
        "no read of its own"
    );
    assert_eq!(sent_blockhash(&rpc.sent()[0]), later);
}

/// Spec §1.6 step 3, Invariant 17: the refresh runs only at a
/// `blockhash_refresh_ms` above 0, from `connect` to the teardown, one per
/// session.
#[tokio::test(start_paused = true)]
async fn the_blockhash_refresh_runs_only_above_0_and_only_while_connected() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, _rx, _cache) = connected(rpc.clone()).await;
    assert_eq!(client.task_count(), IDLE_TASKS);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 0);
    client.stop().expect("stop");

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, _rx, _cache) = connected_refreshing(rpc.clone()).await;
    assert_eq!(client.task_count(), IDLE_TASKS_REFRESHING);
    tokio::time::sleep(Duration::from_millis(2 * REFRESH_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 3);
    client.disconnect().await.expect("disconnect");
    assert_eq!(client.task_count(), 0);
    tokio::time::sleep(Duration::from_millis(4 * REFRESH_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 3, "stopped");
    client.connect().await.expect("reconnect");
    assert_eq!(client.task_count(), IDLE_TASKS_REFRESHING);
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == 4).await;
    tokio::time::sleep(Duration::from_millis(2 * REFRESH_MS)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 6, "one refresh");
    client.stop().expect("stop");
    assert_eq!(client.task_count(), 0);
}

/// Spec §1.6 step 3: each refresh read after the first is sent
/// `blockhash_refresh_ms` after the read before it ended. At 1 000 ms, with
/// reads that take 1 500 ms, reads are sent at 0, 2 500 and 5 000 ms; a
/// schedule that sends a late read as soon as the one before it ends would
/// send at 0, 1 500, 3 000 and 4 500 ms.
#[tokio::test(start_paused = true)]
async fn a_refresh_read_is_sent_its_period_after_the_read_before_it_ended() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.delay_blockhash_reads(Duration::from_millis(1_500));
    let config = DeriverseExecClientConfig {
        blockhash_refresh_ms: 1_000,
        ..Default::default()
    };
    let (mut client, _rx, _cache) = test_client_with(rpc.clone(), config);
    let start = tokio::time::Instant::now();
    client.connect().await.expect("connect");
    tokio::time::sleep_until(start + Duration::from_millis(4_900)).await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        2,
        "sent at 0 and 2 500"
    );
    tokio::time::sleep_until(start + Duration::from_millis(5_100)).await;
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), 3, "and at 5 000");
    client.stop().expect("stop");
}

/// Spec §2.5: a client is built at a `blockhash_refresh_ms` of 0, or of
/// `BLOCKHASH_REFRESH_MS_MIN` to `BLOCKHASH_REUSE_MAX_AGE_MS` / 2, and at no
/// other, by hand or by the factory.
#[tokio::test]
async fn no_client_is_built_at_a_blockhash_refresh_of_1_to_99_or_above_2_500() {
    assert_eq!(
        (
            BLOCKHASH_REUSE_MAX_AGE_MS,
            BLOCKHASH_REFRESH_MS_MIN,
            BLOCKHASH_REFRESH_MS_MAX
        ),
        (5_000, 100, 2_500)
    );
    let factory = DeriverseExecutionClientFactory::new(account_id());
    let cache = || CacheView::new(Rc::new(RefCell::new(Cache::default())));
    for (ms, builds) in [
        (0, true),
        (1, false),
        (99, false),
        (100, true),
        (2_500, true),
        (2_501, false),
        (u64::MAX, false),
    ] {
        let config = DeriverseExecClientConfig {
            blockhash_refresh_ms: ms,
            ..Default::default()
        };
        let by_hand = DeriverseExecutionClient::new(
            factory.core(trader_id(), "DERIVERSE", cache()),
            config.clone(),
        )
        .map(|_| ());
        let by_factory = factory
            .create(
                trader_id(),
                "DERIVERSE",
                &config,
                cache(),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .map(|_| ());
        for (how, built) in [("new", by_hand), ("factory", by_factory)] {
            assert_eq!(built.is_ok(), builds, "{how} at {ms}");
            if let Err(e) = built {
                let text = e.to_string();
                assert!(
                    text.contains("blockhash_refresh_ms") && text.contains(&ms.to_string()),
                    "{how}: {text}"
                );
            }
        }
    }
}

#[tokio::test]
async fn definitive_send_reject_is_rejected_verbatim() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let verbatim = "Transaction simulation failed: Error processing Instruction 2: \
                    custom program error: 0x83";
    rpc.push_send(Err(SendError::Definitive {
        reason: verbatim.to_string(),
        err: None,
    }));
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = limit(
        "O-DEF",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    assert_eq!(
        rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id()),
        verbatim
    );
    assert_eq!(client.in_flight(), 0, "terminal");
    assert_eq!(rpc.calls(Method::SendTransaction), 1);
    assert_eq!(rpc.calls(Method::GetSignatureStatus), 0);
}

/// A send refused at preflight because the simulating node did not hold the
/// blockhash: agave's `-32002` reply, `data.err` `"BlockhashNotFound"`.
fn blockhash_not_found() -> SendError {
    definitive_reject(&serde_json::json!({
        "code": -32002,
        "message": "Transaction simulation failed: Blockhash not found",
        "data": {"err": "BlockhashNotFound", "logs": []},
    }))
}

/// Spec §1.6: a send refused at preflight with `BlockhashNotFound` leaves
/// the transaction pending, never rejected; the same bytes go out again at
/// the first poll, one poll interval after the send, and the order lands.
/// Both are logged at INFO.
#[tokio::test(start_paused = true)]
async fn a_send_refused_blockhash_not_found_is_pending_and_its_order_lands() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.push_send(Err(blockhash_not_found()));
    let mut script = SendScript::confirmed(TX_SLOT, resting_logs(VID, 0, PX_RAW));
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    capture_logs();
    submit(&client, &cache, &gtc("O-BHNF", spot, OrderSide::Buy));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    let sent = rpc.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(
        rpc.resent(),
        sent,
        "the same bytes, once, at the first poll"
    );
    let signature = tx_signature(&sent[0]);
    let info: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, _)| *level == log::Level::Info)
        .map(|(_, msg)| msg)
        .collect();
    for line in [
        format!(
            "deriverse tx: signature={signature} send refused at preflight: BlockhashNotFound; \
             pending"
        ),
        format!("deriverse tx: resend 1 of signature={signature}, 500 ms after its first send"),
    ] {
        assert!(info.contains(&line), "{line} in {info:?}");
    }
}

// ── Client: a send endpoint apart from the read endpoint (spec §1.6 steps 6, 7) ──

/// One endpoint of a client that reads through one endpoint and sends
/// through another: each call is recorded by its method and goes on to
/// `chain`, the venue both endpoints reach. While `replies` holds one, a
/// send is answered with it in place of the chain's answer.
struct Endpoint {
    chain: Arc<ScriptedRpc>,
    calls: std::sync::Mutex<Vec<Method>>,
    replies: std::sync::Mutex<std::collections::VecDeque<SendError>>,
    fault: std::sync::Mutex<Option<Fault>>,
}

/// What an [`Endpoint`] does with each call: it waits `after`, then fails
/// with `fails`, else goes on to the chain.
#[derive(Clone, Copy, Debug)]
struct Fault {
    after: Duration,
    fails: bool,
}

/// Every call fails at once, as behind a gateway whose origin is down.
const ERRORS: Fault = Fault {
    after: Duration::ZERO,
    fails: true,
};
/// No call is answered: each fails at the client's HTTP timeout.
const SILENT: Fault = Fault {
    after: Duration::from_secs(15),
    fails: true,
};

impl Endpoint {
    fn of(chain: &Arc<ScriptedRpc>) -> Arc<Self> {
        Arc::new(Self {
            chain: Arc::clone(chain),
            calls: std::sync::Mutex::default(),
            replies: std::sync::Mutex::default(),
            fault: std::sync::Mutex::default(),
        })
    }

    fn set_fault(&self, fault: Option<Fault>) {
        *self.fault.lock().expect("fault") = fault;
    }

    /// Records the call, then does what the fault says.
    async fn call(&self, method: Method) -> anyhow::Result<()> {
        self.calls.lock().expect("calls").push(method);
        let fault = *self.fault.lock().expect("fault");
        if let Some(Fault { after, fails }) = fault {
            tokio::time::sleep(after).await;
            anyhow::ensure!(!fails, "endpoint down ({method:?})");
        }
        Ok(())
    }

    /// [`Self::call`] of a send, and how long its answer takes: a slow
    /// endpoint has the bytes at once, and only its answer is late.
    async fn send_call(&self, method: Method) -> Result<Duration, SendError> {
        let fault = *self.fault.lock().expect("fault");
        if let Some(Fault {
            after,
            fails: false,
        }) = fault
        {
            self.calls.lock().expect("calls").push(method);
            return Ok(after);
        }
        self.call(method)
            .await
            .map(|()| Duration::ZERO)
            .map_err(|e| SendError::Transport(e.to_string()))
    }

    /// The calls of `methods` since call `from`.
    fn calls_of(&self, from: usize, methods: &[Method]) -> Vec<Method> {
        let calls = self.calls();
        calls[from..]
            .iter()
            .filter(|m| methods.contains(m))
            .copied()
            .collect()
    }

    fn calls(&self) -> Vec<Method> {
        self.calls.lock().expect("calls").clone()
    }

    /// The next of `replies`, else `answer`.
    fn reply(&self, answer: Result<String, SendError>) -> Result<String, SendError> {
        match self.replies.lock().expect("replies").pop_front() {
            Some(error) => Err(error),
            None => answer,
        }
    }
}

#[async_trait::async_trait]
impl SolanaRpc for Endpoint {
    async fn get_account_info(
        &self,
        pubkey: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
        self.call(Method::GetAccountInfo).await?;
        self.chain.get_account_info(pubkey, data_slice).await
    }
    async fn get_program_accounts(
        &self,
        memcmp_offset0_base58: &str,
        data_slice: Option<(u64, u64)>,
    ) -> anyhow::Result<Vec<(String, Vec<u8>)>> {
        self.call(Method::GetProgramAccounts).await?;
        self.chain
            .get_program_accounts(memcmp_offset0_base58, data_slice)
            .await
    }
    async fn get_latest_blockhash(&self) -> anyhow::Result<(String, u64, u64)> {
        self.call(Method::GetLatestBlockhash).await?;
        self.chain.get_latest_blockhash().await
    }
    async fn get_block_height(&self) -> anyhow::Result<u64> {
        self.call(Method::GetBlockHeight).await?;
        self.chain.get_block_height().await
    }
    async fn get_epoch_info(&self) -> anyhow::Result<(u64, u64)> {
        self.call(Method::GetEpochInfo).await?;
        self.chain.get_epoch_info().await
    }
    async fn get_slot(&self) -> anyhow::Result<u64> {
        self.call(Method::GetSlot).await?;
        self.chain.get_slot().await
    }
    async fn get_balance(&self, pubkey: &str) -> anyhow::Result<u64> {
        self.call(Method::GetBalance).await?;
        self.chain.get_balance(pubkey).await
    }
    async fn get_signature_status(
        &self,
        signature: &str,
    ) -> anyhow::Result<Option<SignatureStatus>> {
        self.call(Method::GetSignatureStatus).await?;
        self.chain.get_signature_status(signature).await
    }
    async fn get_signature_status_searched(
        &self,
        signature: &str,
    ) -> anyhow::Result<(u64, Option<SignatureStatus>)> {
        self.call(Method::GetSignatureStatusSearched).await?;
        self.chain.get_signature_status_searched(signature).await
    }
    async fn send_transaction(&self, tx_base64: &str) -> Result<String, SendError> {
        let late = self.send_call(Method::SendTransaction).await?;
        let answer = self.chain.send_transaction(tx_base64).await;
        if !late.is_zero() {
            tokio::time::sleep(late).await;
        }
        self.reply(answer)
    }
    async fn resend_transaction(&self, tx_base64: &str) -> Result<String, SendError> {
        let late = self.send_call(Method::ResendTransaction).await?;
        let answer = self.chain.resend_transaction(tx_base64).await;
        if !late.is_zero() {
            tokio::time::sleep(late).await;
        }
        self.reply(answer)
    }
    async fn get_transaction(&self, signature: &str) -> anyhow::Result<Option<TransactionRead>> {
        self.call(Method::GetTransaction).await?;
        self.chain.get_transaction(signature).await
    }
    async fn get_multiple_accounts(
        &self,
        pubkeys: &[String],
    ) -> anyhow::Result<(u64, Vec<Option<Vec<u8>>>)> {
        self.call(Method::GetMultipleAccounts).await?;
        self.chain.get_multiple_accounts(pubkeys).await
    }
    async fn get_signatures_for_address(
        &self,
        address: &str,
        limit: usize,
    ) -> anyhow::Result<Vec<SignatureEntry>> {
        self.call(Method::GetSignaturesForAddress).await?;
        self.chain.get_signatures_for_address(address, limit).await
    }
}

/// A connected client, at the default config, that reads through `reads`
/// and sends through `sends` (`with_send_rpc`).
async fn connected_through(
    reads: Arc<Endpoint>,
    sends: Arc<Endpoint>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    connected_by(DeriverseExecClientConfig::default(), |client| {
        client.with_rpc(reads, signing_key()).with_send_rpc(sends)
    })
    .await
}

/// A connected client at `config`, over the endpoints `with` gives it.
async fn connected_by(
    config: DeriverseExecClientConfig,
    with: impl FnOnce(DeriverseExecutionClient) -> DeriverseExecutionClient,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let (sender, mut rx) = tokio::sync::mpsc::unbounded_channel();
    replace_exec_event_sender(sender);
    let cache = Rc::new(RefCell::new(Cache::default()));
    let core = DeriverseExecutionClientFactory::new(account_id()).core(
        trader_id(),
        "DERIVERSE",
        CacheView::new(cache.clone()),
    );
    let mut client = with(DeriverseExecutionClient::new(core, config).expect("client"));
    client.start().expect("start");
    client.connect().await.expect("connect");
    drain(&mut rx);
    (client, rx, cache)
}

const SENDS: [Method; 2] = [Method::SendTransaction, Method::ResendTransaction];

/// Spec §1.6 steps 6 and 7: with a send endpoint, the first send and the
/// resend go to it and to no other, and every read of the submit (the
/// blockhash, the statuses, `getEpochInfo`, `getTransaction`) goes to the
/// read endpoint and to no other.
#[tokio::test(start_paused = true)]
async fn with_a_send_endpoint_the_sends_go_there_and_every_read_to_the_read_endpoint() {
    let spot = spot_id().await;
    let chain = Arc::new(ScriptedRpc::mainnet());
    // Unseen by the polls at 0 to 2 s: one resend, at the poll at 2 s;
    // confirmed at 2.5 s.
    let mut script = SendScript::confirmed(TX_SLOT, resting_logs(VID, 0, PX_RAW));
    let mut statuses = vec![None; 5];
    statuses.push(Some(confirmed_status(TX_SLOT, None)));
    script.status = Seq::of(statuses);
    chain.set_send_scripts(vec![script]);
    let (reads, sends) = (Endpoint::of(&chain), Endpoint::of(&chain));
    let (client, mut rx, cache) = connected_through(reads.clone(), sends.clone()).await;
    submit(&client, &cache, &gtc("O-SEND", spot, OrderSide::Buy));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    assert_eq!(sends.calls(), SENDS);
    let read = reads.calls();
    for method in [
        Method::GetLatestBlockhash,
        Method::GetSignatureStatus,
        Method::GetEpochInfo,
        Method::GetTransaction,
    ] {
        assert!(read.contains(&method), "{method:?} not in {read:?}");
    }
    assert!(!read.iter().any(|m| SENDS.contains(m)), "{read:?}");
    assert_eq!(chain.resent(), chain.sent(), "the same bytes, once each");
}

/// Spec §1.6, send errors: the outcome reads the send endpoint's reply. A
/// definitive error there rejects the order with its reason, though the
/// chain behind the read endpoint takes the transaction.
#[tokio::test]
async fn a_definitive_error_of_the_send_endpoint_rejects_the_order() {
    let spot = spot_id().await;
    let chain = Arc::new(ScriptedRpc::mainnet());
    let (reads, sends) = (Endpoint::of(&chain), Endpoint::of(&chain));
    let verbatim = "Transaction simulation failed: Error processing Instruction 2: \
                    custom program error: 0x84";
    sends
        .replies
        .lock()
        .expect("replies")
        .push_back(SendError::Definitive {
            reason: verbatim.to_string(),
            err: None,
        });
    let (client, mut rx, cache) = connected_through(reads.clone(), sends.clone()).await;
    let order = limit(
        "O-SEND-DEF",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    assert_eq!(
        rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id()),
        verbatim
    );
    assert_eq!(client.in_flight(), 0, "terminal");
    assert_eq!(sends.calls(), [Method::SendTransaction]);
    let read = reads.calls();
    assert!(!read.iter().any(|m| SENDS.contains(m)), "{read:?}");
    assert!(!read.contains(&Method::GetSignatureStatus), "{read:?}");
}

/// [`settled`], with or without a blockhash refresh, for an outage: a read of
/// a silent endpoint outlasts the 2 s of `eventually`.
async fn settled_in_outage(
    client: &DeriverseExecutionClient,
    rx: &mut UnboundedReceiver<ExecutionEvent>,
    idle: usize,
) -> Vec<OrderEventAny> {
    let asked = tokio::time::Instant::now();
    while client.task_count() != idle {
        assert!(
            asked.elapsed() < Duration::from_secs(300),
            "{} tasks, {idle} idle; {:?}",
            client.task_count(),
            drained_orders(rx)
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drained_orders(rx)
}

/// A connected client at `config` that reads and sends through `main`, with
/// `spare` its fallback endpoint, and one resting BUY as
/// [`with_resting_order`] leaves it; `scripts` answer the sends after its.
async fn resting_with_fallback(
    config: DeriverseExecClientConfig,
    scripts: Vec<SendScript>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
    Arc<Endpoint>,
    Arc<Endpoint>,
) {
    let spot = spot_id().await;
    let chain = Arc::new(ScriptedRpc::mainnet());
    let mut all = vec![SendScript::confirmed(TX_SLOT, resting_logs(VID, 0, PX_RAW))];
    all.extend(scripts);
    chain.set_send_scripts(all);
    let (main, spare) = (Endpoint::of(&chain), Endpoint::of(&chain));
    let idle = IDLE_TASKS + usize::from(config.blockhash_refresh_ms > 0);
    let (client, mut rx, cache) = connected_by(config, |client| {
        client
            .with_rpc(main.clone(), signing_key())
            .with_fallback_rpc(spare.clone())
    })
    .await;
    let order = gtc("O-REST", spot, OrderSide::Buy);
    submit(&client, &cache, &order);
    let events = settled_in_outage(&client, &mut rx, idle).await;
    for e in &events {
        cache.borrow_mut().update_order(e).expect("cache event");
    }
    assert_eq!(
        shape(&events),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    assert!(spare.calls().is_empty(), "{:?}", spare.calls());
    (client, rx, cache, main, spare)
}

/// Spec §1.6 Fallback: while the main endpoint fails, a cancel and a mass
/// cancel are signed, sent and followed through the fallback endpoint: at
/// once when the main one returns errors, after `fallback_after_ms` when it
/// is silent. One transaction is sent.
#[tokio::test(start_paused = true)]
async fn a_cancel_leaves_through_the_fallback_endpoint_while_the_main_one_fails() {
    let spot = spot_id().await;
    let single = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
    let mass = mass_cancel_logs(&[(VID, QTY_RAW)]);
    for (fault, after_ms, sent_ms) in [
        (ERRORS, 2_000, 0),
        (SILENT, 2_000, 2_000),
        (SILENT, 700, 700),
    ] {
        for (all, logs) in [(false, single.clone()), (true, mass.clone())] {
            let case = format!("{fault:?} after {after_ms}, all {all}");
            let config = DeriverseExecClientConfig {
                fallback_after_ms: after_ms,
                ..Default::default()
            };
            let landed = SendScript::confirmed(TX_SLOT + 1, logs);
            let (client, mut rx, _cache, main, spare) =
                resting_with_fallback(config, vec![landed]).await;
            main.set_fault(Some(fault));
            let before = main.calls().len();
            let asked = tokio::time::Instant::now();
            if all {
                client.cancel_all_orders(cancel_all(spot, None)).unwrap();
            } else {
                client
                    .cancel_order(cancel(spot, "O-REST", vid(VID)))
                    .unwrap();
            }
            while !spare.calls().contains(&Method::SendTransaction) {
                assert!(
                    asked.elapsed() < Duration::from_secs(60),
                    "{case}: not sent"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let took = asked.elapsed().as_millis();
            assert!((sent_ms..sent_ms + 50).contains(&took), "{case}: {took} ms");
            assert_eq!(
                shape(&settled_in_outage(&client, &mut rx, IDLE_TASKS).await),
                [("Canceled", vid(VID))],
                "{case}"
            );
            assert!(main.calls_of(before, &SENDS).is_empty(), "{case}");
            assert_eq!(
                spare.calls_of(0, &SENDS),
                [Method::SendTransaction],
                "{case}"
            );
            assert_eq!(client.in_flight(), 0, "{case}: terminal");
        }
    }
}

/// Spec §1.6 Fallback: a main endpoint slower than `fallback_after_ms`
/// still signs the cancel when the fallback endpoint fails.
#[tokio::test(start_paused = true)]
async fn a_slow_main_endpoint_serves_a_cancel_the_fallback_endpoint_cannot() {
    let spot = spot_id().await;
    let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
    let landed = SendScript::confirmed(TX_SLOT + 1, report);
    let (client, mut rx, _cache, main, spare) =
        resting_with_fallback(DeriverseExecClientConfig::default(), vec![landed]).await;
    main.set_fault(Some(Fault {
        after: Duration::from_secs(3),
        fails: false,
    }));
    spare.set_fault(Some(ERRORS));
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    assert_eq!(
        shape(&settled_in_outage(&client, &mut rx, IDLE_TASKS).await),
        [("Canceled", vid(VID))]
    );
}

/// Spec §1.9 Cancel, the pre-send row, with both endpoints down: the reason
/// holds the failure of each, and nothing is sent.
#[tokio::test(start_paused = true)]
async fn a_cancel_neither_endpoint_can_sign_is_rejected_with_both_reasons() {
    let spot = spot_id().await;
    for fault in [ERRORS, SILENT] {
        let (client, mut rx, _cache, main, spare) =
            resting_with_fallback(DeriverseExecClientConfig::default(), vec![]).await;
        let before = main.calls().len();
        main.set_fault(Some(fault));
        spare.set_fault(Some(fault));
        client
            .cancel_order(cancel(spot, "O-REST", vid(VID)))
            .unwrap();
        let events = settled_in_outage(&client, &mut rx, IDLE_TASKS).await;
        let (reason, _) = cancel_rejected(&events, "O-REST", VID);
        assert!(
            reason.starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: rpc_url: ")),
            "{reason}"
        );
        assert!(reason.contains(": fallback_rpc_url: "), "{reason}");
        let failures = reason.matches("endpoint down (GetLatestBlockhash)").count();
        assert_eq!(failures, 2, "{reason}");
        assert!(main.calls_of(before, &SENDS).is_empty());
        assert!(spare.calls_of(0, &SENDS).is_empty());
        assert_eq!(client.table().entries, the_resting_entry());
    }
}

/// Spec §1.6 Fallback: an order is not signed against the fallback
/// endpoint's blockhash nor sent there, though a cancel just was: the
/// fallback's read never becomes the client's cached one.
#[tokio::test(start_paused = true)]
async fn an_order_is_refused_while_the_main_endpoint_fails() {
    let spot = spot_id().await;
    let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
    let landed = SendScript::confirmed(TX_SLOT + 1, report);
    let config = DeriverseExecClientConfig {
        blockhash_refresh_ms: 1_000,
        ..Default::default()
    };
    let (client, mut rx, cache, main, spare) = resting_with_fallback(config, vec![landed]).await;
    main.set_fault(Some(ERRORS));
    // Past the age at which the client's cached read still signs.
    tokio::time::sleep(Duration::from_secs(6)).await;
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    assert_eq!(
        shape(&settled_in_outage(&client, &mut rx, IDLE_TASKS_REFRESHING).await),
        [("Canceled", vid(VID))]
    );
    let (before, spare_before) = (main.calls().len(), spare.calls().len());
    // Distinct quantity: identical orders sign identical transactions.
    let order = limit(
        "O-NEW",
        spot,
        OrderSide::Buy,
        Quantity::from("0.200000000"),
        TimeInForce::Gtc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    let reason = rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id());
    assert!(
        reason.starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: "))
            && reason.contains("endpoint down (GetLatestBlockhash)"),
        "{reason}"
    );
    assert!(main.calls_of(before, &SENDS).is_empty(), "nothing is sent");
    assert_eq!(
        spare.calls().len(),
        spare_before,
        "the fallback is not asked"
    );
}

/// Spec §1.6 Fallback: once a poll failed the fallback endpoint is polled
/// too, for an order as for a cancel, so a transaction sent just before an
/// outage still gets its outcome.
#[tokio::test(start_paused = true)]
async fn an_order_sent_before_the_outage_is_accepted_through_the_fallback_endpoint() {
    let spot = spot_id().await;
    let logs = resting_logs(VID + 1, 0, PX_RAW - 10_000_000);
    let mut script = SendScript::confirmed(TX_SLOT + 1, logs);
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT + 1, None))]);
    let (client, mut rx, cache, main, spare) =
        resting_with_fallback(DeriverseExecClientConfig::default(), vec![script]).await;
    // Distinct price: identical orders sign identical transactions.
    let order = limit_at(
        "O-LAST",
        spot,
        OrderSide::Buy,
        qty(),
        Price::from("76.710000000"),
        TimeInForce::Gtc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    // Past its send and its first poll, which does not see it.
    tokio::time::sleep(Duration::from_millis(700)).await;
    main.set_fault(Some(ERRORS));
    assert_eq!(
        shape(&settled_in_outage(&client, &mut rx, IDLE_TASKS).await),
        [("Submitted", None), ("Accepted", vid(VID + 1))]
    );
    assert!(spare.calls().contains(&Method::GetTransaction));
    assert!(spare.calls_of(0, &SENDS).is_empty());
}

/// Spec §1.6: a `BlockhashNotFound` reply of the send endpoint leaves the
/// transaction pending, and its resend, at the first poll, goes to the send
/// endpoint; the order lands.
#[tokio::test(start_paused = true)]
async fn a_blockhash_not_found_of_the_send_endpoint_is_pending_and_resent_there() {
    let spot = spot_id().await;
    let chain = Arc::new(ScriptedRpc::mainnet());
    let mut script = SendScript::confirmed(TX_SLOT, resting_logs(VID, 0, PX_RAW));
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
    chain.set_send_scripts(vec![script]);
    let (reads, sends) = (Endpoint::of(&chain), Endpoint::of(&chain));
    sends
        .replies
        .lock()
        .expect("replies")
        .push_back(blockhash_not_found());
    let (client, mut rx, cache) = connected_through(reads.clone(), sends.clone()).await;
    submit(&client, &cache, &gtc("O-SEND-BHNF", spot, OrderSide::Buy));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    assert_eq!(sends.calls(), SENDS);
    let read = reads.calls();
    assert!(!read.iter().any(|m| SENDS.contains(m)), "{read:?}");
    assert_eq!(
        chain.resent(),
        chain.sent(),
        "the same bytes, at the first poll"
    );
}

#[tokio::test(start_paused = true)]
async fn expired_tx_is_canceled_without_venue_id_and_pruned() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The epoch script crosses lvbh on its second answer; the ledger read
    // is absent one slot short of slot_A + 512 (no proof), then at it.
    let mut script = SendScript::expires();
    script.epoch = Seq::of([(SLOT_A, BLOCKHASH_LVBH), (SLOT_A, BLOCKHASH_LVBH + 1)]);
    script.searched = Seq::of([
        (SLOT_A + ROOTING_MARGIN_SLOTS - 1, None),
        (SLOT_A + ROOTING_MARGIN_SLOTS, None),
    ]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = limit(
        "O-EXP",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);

    let events = order_events(&mut rx, 2).await;
    assert_canceled_without_venue_id(&events, order.client_order_id());
    assert_eq!(client.in_flight(), 0, "pruned");
    assert_eq!(rpc.calls(Method::GetEpochInfo), 2);
    assert_eq!(rpc.calls(Method::GetSignatureStatusSearched), 2);
    assert_eq!(rpc.calls(Method::GetTransaction), 0);
}

/// Spec §1.6 step 7: a transaction no status read sees is sent again, the
/// same bytes, at the first poll `REBROADCAST_INTERVAL_MS` after the last
/// send, until the height proof records slot_A, and never after; its order
/// is canceled by the proof as before. Each resend, slot_A and the proof
/// are logged at INFO.
#[tokio::test(start_paused = true)]
async fn an_unseen_order_is_sent_again_until_slot_a_then_canceled_by_the_proof() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // Polls 500 ms apart: the height is past lvbh at the 11th (5 s); the
    // ledger read proves at the third read after it (6 s).
    let mut script = SendScript::expires();
    let mut epoch = vec![(SLOT_A, BLOCKHASH_LVBH); 10];
    epoch.push((SLOT_A, BLOCKHASH_LVBH + 1));
    script.epoch = Seq::of(epoch);
    let short = (SLOT_A + ROOTING_MARGIN_SLOTS - 1, None);
    script.searched = Seq::of([short.clone(), short, (SLOT_A + ROOTING_MARGIN_SLOTS, None)]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    capture_logs();
    let order = ioc_buy("O-UNSEEN", spot, qty());
    submit(&client, &cache, &order);
    tokio::time::sleep(Duration::from_secs(10)).await;

    assert_canceled_without_venue_id(&settled(&client, &mut rx).await, order.client_order_id());
    let sent = rpc.sent();
    assert_eq!(sent.len(), 1);
    assert_eq!(rpc.resent(), [sent[0].clone(), sent[0].clone()]);
    let signature = tx_signature(&sent[0]);
    let info: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, _)| *level == log::Level::Info)
        .map(|(_, msg)| msg)
        .filter(|msg| msg.contains(&signature))
        .collect();
    // The first is the transaction's own line.
    assert_eq!(
        info[1..],
        [
            format!(
                "deriverse tx: resend 1 of signature={signature}, 2000 ms after its first send"
            ),
            format!(
                "deriverse tx: resend 2 of signature={signature}, 4000 ms after its first send"
            ),
            format!(
                "deriverse tx: signature={signature} block height {} > lvbh={BLOCKHASH_LVBH}: \
                 slot_A={SLOT_A}",
                BLOCKHASH_LVBH + 1
            ),
            format!(
                "deriverse tx: signature={signature} expired: a searched read at context.slot={} \
                 (slot_A={SLOT_A}) holds no status",
                SLOT_A + ROOTING_MARGIN_SLOTS
            ),
        ],
        "{info:?}"
    );
}

#[tokio::test]
async fn confirmed_program_error_is_rejected_never_accepted() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The logs hold a place and fills; the on-chain error wins.
    rpc.set_send_scripts(vec![SendScript::confirmed_err(
        TX_SLOT,
        fixture_logs("tx_2m7vZAmp"),
        Some(instruction_error(2, 131)),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = limit(
        "O-PROG",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    assert_eq!(
        rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id()),
        format!(r#"{DERIVERSE_PROGRAM_ERROR}: {{"InstructionError":[2,{{"Custom":131}}]}}"#)
    );
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// A transaction error is the endpoint's text: it went into the reject
/// reason whole and as sent.
#[tokio::test]
async fn the_text_of_a_program_error_is_escaped_and_bounded_in_the_reject_reason() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let text = format!("\u{9b}31m{}", "x".repeat(1_000_000));
    let err = serde_json::json!({"InstructionError": [2, {"BorshIoError": text}]});
    rpc.set_send_scripts(vec![SendScript::confirmed_err(TX_SLOT, vec![], Some(err))]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = limit(
        "O-PROG-TEXT",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    let reason = rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id());
    let start = format!(
        r#"{DERIVERSE_PROGRAM_ERROR}: {{"InstructionError":[2,{{"BorshIoError":"\u{{9b}}31mxxx"#
    );
    assert!(reason.starts_with(&start), "the reason's start");
    assert!(reason.len() < 20_000, "{} bytes of reason", reason.len());
    assert!(reason.ends_with(" bytes)"), "no size at the cut");
}

/// The live rung-A preflight reject (`fixtures/send_reject_o3yEiKuD.json`):
/// NoTradeIOC (210) raised by instruction 2, the spot order.
fn no_trade_ioc_fixture() -> serde_json::Value {
    serde_json::from_str(include_str!("fixtures/send_reject_o3yEiKuD.json")).expect("fixture")
}

/// `{"InstructionError":[index,{"Custom":code}]}`.
fn instruction_error(index: u8, code: u32) -> serde_json::Value {
    serde_json::json!({"InstructionError": [index, {"Custom": code}]})
}

/// The order events of one LIMIT IOC BUY `id` whose send answers `send` and
/// whose confirm script is `script`; asserts the ledger entry is terminal.
async fn ioc_outcome(
    id: &str,
    send: Result<(), SendError>,
    script: SendScript,
) -> (Vec<OrderEventAny>, ClientOrderId) {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.push_send(send);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = ioc_buy(id, spot, qty());
    submit(&client, &cache, &order);
    let events = order_events(&mut rx, 2).await;
    assert_eq!(client.in_flight(), 0, "terminal");
    (events, order.client_order_id())
}

/// `events` is exactly `[Submitted, Canceled(venue_order_id None)]` of `cid`.
fn assert_canceled_without_venue_id(events: &[OrderEventAny], cid: ClientOrderId) {
    assert_eq!(events.len(), 2, "{events:?}");
    assert!(
        matches!(&events[0], OrderEventAny::Submitted(s) if s.client_order_id == cid),
        "{events:?}"
    );
    let OrderEventAny::Canceled(c) = &events[1] else {
        panic!("expected Canceled, got {events:?}");
    };
    assert_eq!((c.client_order_id, c.venue_order_id), (cid, None));
}

#[tokio::test]
async fn no_trade_ioc_preflight_reject_is_canceled_without_venue_id() {
    let send = Err(definitive_reject(&no_trade_ioc_fixture()["error"]));
    let (events, cid) = ioc_outcome("O-NTI-PRE", send, SendScript::default()).await;
    assert_canceled_without_venue_id(&events, cid);
}

#[tokio::test]
async fn no_trade_ioc_confirmed_is_canceled_without_venue_id() {
    let logs = no_trade_ioc_fixture()["error"]["data"]["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|l| l.as_str().expect("log line").to_string())
        .collect();
    let script = SendScript::confirmed_err(TX_SLOT, logs, Some(instruction_error(2, 210)));
    let (events, cid) = ioc_outcome("O-NTI-CONF", Ok(()), script).await;
    assert_canceled_without_venue_id(&events, cid);
}

/// Code 210 from another instruction (index 1: ComputeBudget; index 3: none
/// of ours), or another code from the spot order, keeps its reject row.
#[tokio::test]
async fn other_instruction_or_code_is_not_no_trade_ioc() {
    for (id, index, code) in [("O-PRE-1", 1, 210), ("O-PRE-131", 2, 131)] {
        let verbatim = format!(
            "Transaction simulation failed: Error processing Instruction {index}: \
             custom program error: {code:#x}"
        );
        let send = Err(SendError::Definitive {
            reason: verbatim.clone(),
            err: Some(instruction_error(index, code)),
        });
        let (events, cid) = ioc_outcome(id, send, SendScript::default()).await;
        assert_eq!(rejected_reason(&events, cid), verbatim, "{id}");
    }
    for (id, index) in [("O-CONF-1", 1), ("O-CONF-3", 3)] {
        let err = instruction_error(index, 210);
        let script = SendScript::confirmed_err(TX_SLOT, vec![], Some(err.clone()));
        let (events, cid) = ioc_outcome(id, Ok(()), script).await;
        assert_eq!(
            rejected_reason(&events, cid),
            format!("{DERIVERSE_PROGRAM_ERROR}: {err}"),
            "{id}"
        );
    }
}

// ── Client: IOC outcomes, transport failure, post-confirm account state (spec §1.8, §1.9) ──

/// `P.order_id` of the synthetic place report.
const VID: i64 = 700;

/// Instrument 0's venue order id of `order_id` (spec §1.9).
fn vid(order_id: i64) -> Option<VenueOrderId> {
    Some(venue_order_id((0, order_id)))
}

fn place_report(qty_raw: i64) -> SpotPlaceOrderReport {
    SpotPlaceOrderReport {
        tag: log_type::SPOT_PLACE_ORDER,
        ioc: 1,
        client_id: ClientId(65),
        order_id: VID,
        qty: qty_raw,
        price: 76_720_000_000,
        seq_no: 10,
        ..Default::default()
    }
}

/// A fill against resting order 690 of client 13 at 76.72.
fn fill_report(qty_raw: i64, seq_no: i64) -> SpotFillOrderReport {
    SpotFillOrderReport {
        tag: log_type::SPOT_FILL_ORDER,
        side: 1,
        client_id: ClientId(13),
        order_id: 690,
        qty: qty_raw,
        price: 76_720_000_000,
        seq_no,
        ..Default::default()
    }
}

fn fees_report(fees: i64) -> SpotFeesReport {
    SpotFeesReport {
        tag: log_type::SPOT_FEES,
        fees,
        seq_no: 99,
        ..Default::default()
    }
}

fn new_order_report(qty_raw: i64) -> SpotNewOrderReport {
    SpotNewOrderReport {
        tag: log_type::SPOT_NEW_ORDER,
        qty: qty_raw,
        seq_no: 12,
        ..Default::default()
    }
}

/// `(kind, venue_order_id)` per event.
fn shape(events: &[OrderEventAny]) -> Vec<(&'static str, Option<VenueOrderId>)> {
    events
        .iter()
        .map(|e| {
            let kind = match e {
                OrderEventAny::Submitted(_) => "Submitted",
                OrderEventAny::Accepted(_) => "Accepted",
                OrderEventAny::Filled(_) => "Filled",
                OrderEventAny::Canceled(_) => "Canceled",
                OrderEventAny::Rejected(_) => "Rejected",
                OrderEventAny::Updated(_) => "Updated",
                OrderEventAny::CancelRejected(_) => "CancelRejected",
                OrderEventAny::CancelDenied(_) => "CancelDenied",
                _ => "other",
            };
            (kind, e.venue_order_id())
        })
        .collect()
}

/// `(trade_id, last_qty, last_px, commission, liquidity_side, currency)`
/// of one `OrderFilled`, as displayed.
type FillShown = (String, String, String, String, LiquiditySide, String);

/// A taker fill in USDC.
fn taker_usdc(trade_id: &str, qty: &str, px: &str, commission: &str) -> FillShown {
    (
        trade_id.to_string(),
        qty.to_string(),
        px.to_string(),
        commission.to_string(),
        LiquiditySide::Taker,
        "USDC".to_string(),
    )
}

fn fills_shown(events: &[OrderEventAny]) -> Vec<FillShown> {
    events
        .iter()
        .filter_map(|e| match e {
            OrderEventAny::Filled(f) => Some((
                f.trade_id.to_string(),
                f.last_qty.to_string(),
                f.last_px.to_string(),
                f.commission.map(|c| c.to_string()).unwrap_or_default(),
                f.liquidity_side,
                f.currency.code.to_string(),
            )),
            _ => None,
        })
        .collect()
}

/// Every order event in `rx` once the submit tasks have finished (the
/// account-state interval task remains).
async fn settled(
    client: &DeriverseExecutionClient,
    rx: &mut UnboundedReceiver<ExecutionEvent>,
) -> Vec<OrderEventAny> {
    eventually(|| client.task_count() == IDLE_TASKS).await;
    drained_orders(rx)
}

fn ioc_buy(id: &str, spot: InstrumentId, qty: Quantity) -> OrderAny {
    limit(id, spot, OrderSide::Buy, qty, TimeInForce::Ioc, NO_FLAGS)
}

#[tokio::test]
async fn ioc_place_only_emits_accepted_then_canceled() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-PLACE", spot, qty()));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Canceled", vid(VID))
        ]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
}

#[tokio::test]
async fn ioc_no_place_emits_canceled_without_venue_id() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[]),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-NONE", spot, qty()));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Submitted", None), ("Canceled", None)]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
}

#[tokio::test]
async fn crossing_ioc_fixture_fills_by_position() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        fixture_logs("tx_2m7vZAmp"),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = ioc_buy("O-CROSS", spot, Quantity::from("0.064514173"));
    submit(&client, &cache, &order);
    let events = settled(&client, &mut rx).await;
    // P.order_id 17 782 742; the first fill is a resting order's, the
    // second the pool's; both are ours by position (spec §1.5, §1.9).
    let v = vid(17_782_742);
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Accepted", v),
            ("Filled", v),
            ("Filled", v)
        ]
    );
    assert_eq!(
        fills_shown(&events),
        [
            taker_usdc(
                "0-54698712",
                "0.060904329",
                "76.720000000",
                "0.00000000 USDC"
            ),
            taker_usdc(
                "0-54698713",
                "0.003609844",
                "76.717442637",
                "0.00024600 USDC"
            ),
        ]
    );
    for e in &events[2..] {
        let OrderEventAny::Filled(f) = e else {
            unreachable!()
        };
        assert_eq!(
            (f.client_order_id, f.order_side),
            (order.client_order_id(), OrderSide::Buy)
        );
    }
    assert_eq!(client.in_flight(), 0, "terminal");
}

#[tokio::test]
async fn partial_fill_emits_cancel_after_fills() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[
            bytemuck::bytes_of(&place_report(100_000_000)),
            bytemuck::bytes_of(&fill_report(60_000_000, 11)),
            bytemuck::bytes_of(&fees_report(300)),
        ]),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-PART", spot, qty()));
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Filled", vid(VID)),
            ("Canceled", vid(VID))
        ]
    );
    assert_eq!(
        fills_shown(&events),
        [taker_usdc(
            "0-11",
            "0.060000000",
            "76.720000000",
            "0.00030000 USDC"
        )]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
}

#[tokio::test]
async fn anomaly_rows_retain_entry_and_emit_no_terminal() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let place = place_report(100_000_000);
    let fill = fill_report(60_000_000, 11);
    let mut truncated =
        program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&fill)]);
    truncated.pop();
    truncated.push(LOG_TRUNCATED.to_string());
    rpc.set_send_scripts(vec![
        SendScript::confirmed(
            TX_SLOT,
            program_data_lines(&[
                bytemuck::bytes_of(&place),
                bytemuck::bytes_of(&fill),
                bytemuck::bytes_of(&new_order_report(40_000_000)),
            ]),
        ),
        SendScript::confirmed(TX_SLOT, program_data_lines(&[bytemuck::bytes_of(&fill)])),
        SendScript::confirmed(TX_SLOT, truncated),
        SendScript::confirmed(TX_SLOT, Vec::new()),
    ]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    capture_logs();
    let rows = [
        (
            "O-NEW",
            vec![
                ("Submitted", None),
                ("Accepted", vid(VID)),
                ("Filled", vid(VID)),
            ],
            "SpotNewOrder after the place",
        ),
        (
            "O-NOPLACE",
            vec![("Submitted", None)],
            "1 SpotFillOrder line(s) without a SpotPlaceOrder",
        ),
        (
            "O-TRUNC",
            vec![
                ("Submitted", None),
                ("Accepted", vid(VID)),
                ("Filled", vid(VID)),
            ],
            "logs truncated",
        ),
        ("O-NOLOGS", vec![("Submitted", None)], "no log messages"),
    ];
    for (k, (id, expected, why)) in rows.into_iter().enumerate() {
        // Distinct quantities: identical orders sign identical transactions.
        let q = Quantity::new(0.1 * (k + 1) as f64, 9);
        submit(&client, &cache, &ioc_buy(id, spot, q));
        assert_eq!(shape(&settled(&client, &mut rx).await), expected, "{id}");
        assert_eq!(client.in_flight(), k + 1, "{id}: retained");
        let signature = tx_signature(&rpc.sent()[k]);
        let errors: Vec<String> = captured_logs()
            .into_iter()
            .filter(|(level, msg)| *level == log::Level::Error && msg.contains(&signature))
            .map(|(_, msg)| msg)
            .collect();
        assert_eq!(errors.len(), 1, "{id}: {errors:?}");
        assert!(errors[0].contains(why), "{id}: {}", errors[0]);
    }
}

#[tokio::test(start_paused = true)]
async fn transport_failure_pending_until_expiry_proven_then_canceled() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.push_send(Err(SendError::Transport("connection reset".to_string())));
    // Poll 1: height ≤ lvbh. Poll 2: height past lvbh, the ledger read
    // answered one slot short of slot_A + 512. Poll 3: proven.
    let mut script = SendScript::expires();
    script.epoch = Seq::of([(SLOT_A, BLOCKHASH_LVBH), (SLOT_A, BLOCKHASH_LVBH + 1)]);
    script.searched = Seq::of([
        (SLOT_A + ROOTING_MARGIN_SLOTS - 1, None),
        (SLOT_A + ROOTING_MARGIN_SLOTS, None),
    ]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-TRANS", spot, qty()));

    eventually(|| rpc.calls(Method::GetSignatureStatusSearched) == 1).await;
    let pending = drained_orders(&mut rx);
    assert_eq!(shape(&pending), [("Submitted", None)], "pending: no event");
    assert_eq!(client.in_flight(), 1, "pending: retained");

    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", None)]
    );
    assert_eq!(client.in_flight(), 0, "pruned");
    assert_eq!(rpc.calls(Method::SendTransaction), 1);
    assert_eq!(rpc.calls(Method::GetEpochInfo), 2);
    assert_eq!(rpc.calls(Method::GetSignatureStatusSearched), 2);
    assert_eq!(rpc.calls(Method::GetTransaction), 0);
}

#[tokio::test(start_paused = true)]
async fn transport_failure_then_lands_resolves_from_confirmation() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.push_send(Err(SendError::Transport("operation timed out".to_string())));
    let mut script = SendScript::confirmed(TX_SLOT, fixture_logs("tx_2m7vZAmp"));
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-LANDS", spot, Quantity::from("0.064514173")),
    );
    let v = vid(17_782_742);
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", v),
            ("Filled", v),
            ("Filled", v)
        ]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
    assert_eq!(rpc.calls(Method::GetSignatureStatus), 2);
    assert_eq!(rpc.calls(Method::GetTransaction), 1);
}

/// Spec §1.6 step 7: a resend's reply enters no outcome. A resend skips
/// preflight; refused by a node whose processed bank lacks the lookup table
/// (agave's `-32602 invalid transaction`), or failed in transport, the order
/// lands on its status as if both had answered its signature.
#[tokio::test(start_paused = true)]
async fn a_resend_answered_with_an_error_never_rejects_its_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.push_resend(Err(definitive_reject(&serde_json::json!({
        "code": -32602,
        "message": "invalid transaction: Transaction loads an address table account that \
                    doesn't exist",
    }))));
    rpc.push_resend(Err(SendError::Transport("connection reset".to_string())));
    // Unseen at the ten polls through 4.5 s (resends at 2 s and 4 s), then
    // confirmed with fills.
    let mut script = SendScript::confirmed(TX_SLOT, fixture_logs("tx_2m7vZAmp"));
    let mut status = vec![None; 10];
    status.push(Some(confirmed_status(TX_SLOT, None)));
    script.status = Seq::of(status);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-RESENT", spot, Quantity::from("0.064514173")),
    );
    tokio::time::sleep(Duration::from_secs(6)).await;
    let v = vid(17_782_742);
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", v),
            ("Filled", v),
            ("Filled", v)
        ]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
    assert_eq!(rpc.calls(Method::ResendTransaction), 2);
}

#[tokio::test(start_paused = true)]
async fn ledger_holds_through_pending_and_prunes_on_terminal() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut script = SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]),
    );
    script.status = Seq::of([None, None, Some(confirmed_status(TX_SLOT, None))]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    assert_eq!(client.in_flight(), 0);
    submit(&client, &cache, &ioc_buy("O-LEDGER", spot, qty()));

    for polls in 1..=2 {
        eventually(|| rpc.calls(Method::GetSignatureStatus) == polls).await;
        assert_eq!(
            client.in_flight(),
            1,
            "pending after poll {polls}: retained"
        );
    }
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Canceled", vid(VID))
        ]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// A transaction seen at its first status read costs the endpoint no
/// resend: one blockhash read, one send, one status read, one
/// `getTransaction` (spec §1.6).
#[tokio::test(start_paused = true)]
async fn a_transaction_seen_at_its_first_status_read_is_sent_once() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (_client, _rx, _cache) = with_resting_order(&rpc, vec![]).await;
    assert_eq!(
        [
            Method::GetLatestBlockhash,
            Method::SendTransaction,
            Method::ResendTransaction,
            Method::GetSignatureStatus,
            Method::GetTransaction,
        ]
        .map(|m| rpc.calls(m)),
        [1, 1, 0, 1, 1]
    );
}

#[tokio::test]
async fn one_outcome_shares_the_response_arrival_ts() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        fixture_logs("tx_2m7vZAmp"),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-TS", spot, Quantity::from("0.064514173")),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(events.len(), 4, "{events:?}");
    let outcome: Vec<UnixNanos> = events[1..].iter().map(OrderEventAny::ts_event).collect();
    assert!(outcome.iter().all(|ts| *ts == outcome[0]), "{outcome:?}");
    let answered = rpc.answer_times(Method::GetTransaction);
    assert_eq!(answered.len(), 1);
    assert!(
        outcome[0].as_u64() >= answered[0],
        "{outcome:?} vs {answered:?}"
    );
}

/// The reject reason of one LIMIT IOC whose send gets `Definitive(verbatim)`
/// (no poll: the confirm script goes unread).
async fn definitive_reject_reason(id: &str, verbatim: &str) -> String {
    let send = Err(SendError::Definitive {
        reason: verbatim.to_string(),
        err: None,
    });
    let (events, cid) = ioc_outcome(id, send, SendScript::default()).await;
    rejected_reason(&events, cid)
}

#[tokio::test]
async fn oversell_132_surfaces_verbatim() {
    let verbatim = "Transaction simulation failed: Error processing Instruction 2: \
                    custom program error: 0x84";
    assert_eq!(definitive_reject_reason("O-132", verbatim).await, verbatim);
}

#[tokio::test]
async fn no_local_band_or_min_size_check() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let verbatim = "Transaction simulation failed: Error processing Instruction 2: \
                    custom program error: 0x82";
    for _ in 0..2 {
        rpc.push_send(Err(SendError::Definitive {
            reason: verbatim.to_string(),
            err: None,
        }));
    }
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let orders = [
        // A BUY 50% through the book (1.5 × 76.72).
        limit_at(
            "O-BAND",
            spot,
            OrderSide::Buy,
            qty(),
            Price::from("115.080000000"),
            TimeInForce::Ioc,
            NO_FLAGS,
        ),
        // 0.001 WSOL.
        ioc_buy("O-MIN", spot, Quantity::from("0.001000000")),
    ];
    for order in &orders {
        submit(&client, &cache, order);
        assert_eq!(
            rejected_reason(&order_events(&mut rx, 2).await, order.client_order_id()),
            verbatim
        );
    }
    let sent: Vec<_> = rpc.sent().iter().map(|b| sent_new_spot_order(b)).collect();
    assert_eq!(sent.len(), 2, "both reach send_transaction");
    assert_eq!(
        (sent[0].price, sent[0].amount.value),
        (115_080_000_000, 100_000_000)
    );
    assert_eq!(
        (sent[1].price, sent[1].amount.value),
        (76_720_000_000, 1_000_000)
    );
    assert_eq!(client.in_flight(), 0);
}

#[tokio::test]
async fn post_confirm_account_state_follows_the_order_events() {
    let primary = venue_ctx().await.client_primary.to_string();
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[TX_SLOT - 5, TX_SLOT],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 12_340_000)]),
    );
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        fixture_logs("tx_2m7vZAmp"),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    assert_eq!(client.last_read_slot(), TX_SLOT - 5, "connect's read");
    submit(
        &client,
        &cache,
        &ioc_buy("O-POST", spot, Quantity::from("0.064514173")),
    );
    eventually(|| client.task_count() == IDLE_TASKS).await;
    let events = drain(&mut rx);
    let kinds: Vec<&str> = events
        .iter()
        .map(|e| match e {
            ExecutionEvent::Order(o) => shape(std::slice::from_ref(o))[0].0,
            ExecutionEvent::Account(_) => "Account",
            _ => "other",
        })
        .collect();
    assert_eq!(
        kinds,
        ["Submitted", "Accepted", "Filled", "Filled", "Account"]
    );
    let ExecutionEvent::Order(last_fill) = &events[3] else {
        unreachable!()
    };
    let ExecutionEvent::Account(state) = &events[4] else {
        unreachable!()
    };
    assert!(state.is_reported);
    assert!(state.ts_event >= last_fill.ts_event());
    assert_eq!(client.last_read_slot(), TX_SLOT);
    // The read follows the confirmation.
    let read_at = *rpc
        .answer_times(Method::GetMultipleAccounts)
        .last()
        .unwrap();
    assert!(read_at >= rpc.answer_times(Method::GetTransaction)[0]);
}

#[tokio::test]
async fn post_confirm_read_below_confirmed_slot_is_not_emitted() {
    let primary = venue_ctx().await.client_primary.to_string();
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // connect at 100; the post-confirm read one slot below the confirmed
    // slot; then a query_account read at it.
    rpc.set_account(
        &primary,
        &[100, TX_SLOT - 1, TX_SLOT],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 12_340_000)]),
    );
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    assert_eq!(client.last_read_slot(), 100);
    submit(&client, &cache, &ioc_buy("O-BELOW", spot, qty()));
    eventually(|| client.task_count() == IDLE_TASKS).await;
    let primary_reads = || rpc.account_state_calls().len();
    assert_eq!(primary_reads(), 2, "the post-confirm read ran");
    let events = drain(&mut rx);
    assert!(account_states(&events).is_empty(), "{events:?}");
    assert_eq!(client.last_read_slot(), 100);

    client.query_account(query()).unwrap();
    eventually(|| client.task_count() == IDLE_TASKS).await;
    assert_eq!(primary_reads(), 3);
    assert_eq!(account_states(&drain(&mut rx)).len(), 1);
    assert_eq!(client.last_read_slot(), TX_SLOT);
}

// ── Client: cancel, modify, query, reports, teardown, re-poll (spec §2.4, Inv 16, 17) ──

/// The order events already in `rx`.
fn drained_orders(rx: &mut UnboundedReceiver<ExecutionEvent>) -> Vec<OrderEventAny> {
    drain(rx)
        .into_iter()
        .filter_map(|e| match e {
            ExecutionEvent::Order(o) => Some(o),
            _ => None,
        })
        .collect()
}

/// Cache `order` as accepted (open) under instrument 0's venue order id of
/// `order_id`.
fn cache_open(cache: &Rc<RefCell<Cache>>, order: &OrderAny, order_id: i64) {
    let ts = UnixNanos::default();
    let mut c = cache.borrow_mut();
    c.add_order(order.clone(), None, Some(exec_client_id()), false)
        .expect("cache order");
    c.update_order(&OrderEventAny::Submitted(OrderSubmitted::new(
        trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        account_id(),
        UUID4::new(),
        ts,
        ts,
    )))
    .expect("submitted");
    c.update_order(&OrderEventAny::Accepted(OrderAccepted::new(
        trader_id(),
        order.strategy_id(),
        order.instrument_id(),
        order.client_order_id(),
        venue_order_id((0, order_id)),
        account_id(),
        UUID4::new(),
        ts,
        ts,
        false,
    )))
    .expect("accepted");
}

type Denial = (&'static str, ClientOrderId, Option<VenueOrderId>, String);

/// `(kind, client_order_id, venue_order_id, reason)` per event; each is a
/// cancel or modify denial of `instrument_id` by `strategy_id()`.
fn denials(events: &[OrderEventAny], instrument_id: InstrumentId) -> Vec<Denial> {
    events
        .iter()
        .map(|e| {
            assert_eq!(
                (e.strategy_id(), e.instrument_id()),
                (strategy_id(), instrument_id)
            );
            match e {
                OrderEventAny::CancelDenied(r) => (
                    "CancelDenied",
                    r.client_order_id,
                    r.venue_order_id,
                    r.reason.to_string(),
                ),
                OrderEventAny::ModifyDenied(r) => (
                    "ModifyDenied",
                    r.client_order_id,
                    r.venue_order_id,
                    r.reason.to_string(),
                ),
                other => panic!("expected a cancel or modify denial, got {other:?}"),
            }
        })
        .collect()
}

fn denial(
    kind: &'static str,
    cid: &str,
    venue_order_id: Option<VenueOrderId>,
    reason: &str,
) -> Denial {
    (
        kind,
        ClientOrderId::from(cid),
        venue_order_id,
        reason.to_string(),
    )
}

fn cancel(
    instrument_id: InstrumentId,
    cid: &str,
    venue_order_id: Option<VenueOrderId>,
) -> CancelOrder {
    CancelOrder::new(
        trader_id(),
        Some(exec_client_id()),
        strategy_id(),
        instrument_id,
        ClientOrderId::from(cid),
        venue_order_id,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn cancel_all(instrument_id: InstrumentId, side: Option<OrderSide>) -> CancelAllOrders {
    CancelAllOrders::new(
        trader_id(),
        Some(exec_client_id()),
        strategy_id(),
        instrument_id,
        side,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn order_reports(instrument_id: Option<InstrumentId>) -> GenerateOrderStatusReports {
    GenerateOrderStatusReports::new(
        UUID4::new(),
        UnixNanos::default(),
        true,
        instrument_id,
        None,
        None,
        None,
        None,
    )
}

fn fill_reports(
    instrument_id: Option<InstrumentId>,
    venue_order_id: Option<VenueOrderId>,
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> GenerateFillReports {
    GenerateFillReports::new(
        UUID4::new(),
        UnixNanos::default(),
        instrument_id,
        venue_order_id,
        start,
        end,
        None,
        None,
    )
}

/// Our `SpotClientInfo` with these `bids_entry` / `asks_entry` (order
/// count = the high u16, spec §1.8).
fn resting(bids_entry: u32, asks_entry: u32) -> SpotClientInfo {
    SpotClientInfo {
        bids_entry,
        asks_entry,
        ..our_row((0, 0), (0, 0))
    }
}

/// ClientPrimary (client 65: 12.34 USDC, instrument 0's `SpotOrders` row at
/// temp_id 1) and that row, both at slot 200; their addresses.
async fn script_spot_orders(rpc: &ScriptedRpc, row: SpotClientInfo) -> (String, String) {
    let ctx = venue_ctx().await;
    let primary = ctx.client_primary.to_string();
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    rpc.set_account(
        &primary,
        &[200],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 12_340_000), spot_orders_row(1)]),
    );
    rpc.set_account(&infos, &[200], infos_with(1, row));
    (primary, infos)
}

/// Sent, never confirmed and never provably expired (height stays at lvbh).
fn pending_script() -> SendScript {
    let mut script = SendScript::expires();
    script.epoch = Seq::of([(SLOT_A, BLOCKHASH_LVBH)]);
    script
}

/// A Deriverse perp id outside the spot instrument map.
fn perp_id() -> InstrumentId {
    InstrumentId::from("WSOL-USDC-PERP.DERIVERSE")
}

/// A cancel whose venue order id names no entry of the table is denied
/// locally (spec §1.9 Cancel, Invariant 6). The id is the command's, else the
/// cached order's.
#[tokio::test]
async fn a_cancel_naming_no_entry_is_denied_per_order_no_rpc() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    cache_open(&cache, &ioc_buy("O-C1", spot, qty()), 711);
    let calls = rpc.total_calls();
    client.cancel_order(cancel(spot, "O-C1", None)).unwrap();
    // An id that is none of this venue's.
    let foreign = Some(VenueOrderId::new("712"));
    client
        .batch_cancel_orders(BatchCancelOrders::new(
            trader_id(),
            Some(exec_client_id()),
            strategy_id(),
            spot,
            vec![cancel(spot, "O-C2", foreign), cancel(spot, "O-C3", None)],
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    assert_eq!(
        denials(&drained_orders(&mut rx), spot),
        [
            denial("CancelDenied", "O-C1", vid(711), DERIVERSE_NOT_RESTING),
            denial("CancelDenied", "O-C2", foreign, DERIVERSE_NOT_RESTING),
            denial("CancelDenied", "O-C3", None, DERIVERSE_NOT_RESTING),
        ]
    );
    assert_eq!(rpc.total_calls(), calls, "no RPC");
    assert_eq!((client.in_flight(), client.task_count()), (0, IDLE_TASKS));
}

/// The command each cancel or modify denial answers.
fn causes(events: &[OrderEventAny]) -> Vec<Option<UUID4>> {
    events
        .iter()
        .map(|e| match e {
            OrderEventAny::CancelDenied(r) => r.causation_id,
            OrderEventAny::ModifyDenied(r) => r.causation_id,
            other => panic!("expected a cancel or modify denial, got {other:?}"),
        })
        .collect()
}

#[tokio::test]
async fn a_denial_names_the_command_it_refuses() {
    let spot = spot_id().await;
    let (client, mut rx, cache) = connected(Arc::new(ScriptedRpc::mainnet())).await;
    cache_open(&cache, &ioc_buy("O-N1", spot, qty()), 731);
    let modify = |cid: &str| {
        ModifyOrder::new(
            trader_id(),
            Some(exec_client_id()),
            strategy_id(),
            spot,
            ClientOrderId::from(cid),
            None,
            Some(Quantity::from("0.200000000")),
            None,
            None,
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        )
    };
    let single = cancel(spot, "O-N1", vid(731));
    // A batch member is refused under its own command, not the batch's.
    let member = cancel(spot, "O-N2", None);
    let batch = BatchCancelOrders::new(
        trader_id(),
        Some(exec_client_id()),
        strategy_id(),
        spot,
        vec![member.clone()],
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    let (cached, gone) = (modify("O-N1"), modify("O-GONE"));
    let expected = [
        single.command_id,
        member.command_id,
        cached.command_id,
        gone.command_id,
    ]
    .map(Some);

    client.cancel_order(single).unwrap();
    client.batch_cancel_orders(batch).unwrap();
    client.modify_order(cached).unwrap();
    client.modify_order(gone).unwrap();
    assert_eq!(causes(&drained_orders(&mut rx)), expected);
}

/// `cancel_all_orders` targets the table's entries: with none on the
/// command's instrument and side it emits nothing and sends nothing, whatever
/// the cache holds open (spec §1.9 Cancel).
#[tokio::test]
async fn cancel_all_with_no_entry_does_nothing() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    cache_open(&cache, &ioc_buy("O-BUY", spot, qty()), 721);
    cache_open(&cache, &ioc_buy("O-PERP", perp_id(), qty()), 723);
    let calls = rpc.total_calls();
    for (instrument, side) in [
        (spot, Some(OrderSide::Buy)),
        (spot, None),
        (perp_id(), Some(OrderSide::Sell)),
    ] {
        client
            .cancel_all_orders(cancel_all(instrument, side))
            .unwrap();
    }
    assert!(drained_orders(&mut rx).is_empty());
    assert_eq!(rpc.total_calls(), calls, "no RPC");
    assert_eq!((client.in_flight(), client.task_count()), (0, IDLE_TASKS));
}

#[tokio::test]
async fn query_order_emits_nothing_no_rpc() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    cache_open(&cache, &ioc_buy("O-Q", spot, qty()), 731);
    let calls = rpc.total_calls();
    client
        .query_order(QueryOrder::new(
            trader_id(),
            Some(exec_client_id()),
            strategy_id(),
            spot,
            ClientOrderId::from("O-Q"),
            vid(731),
            UUID4::new(),
            UnixNanos::default(),
            None,
            None,
        ))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(client.task_count(), IDLE_TASKS, "the two intervals only");
    assert!(drain(&mut rx).is_empty());
    assert_eq!(rpc.total_calls(), calls, "no RPC");
}

#[tokio::test]
async fn fill_reports_served_from_session_record_no_rpc() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        fixture_logs("tx_2m7vZAmp"),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let all = || fill_reports(None, None, None, None);
    assert!(client
        .generate_fill_reports(all())
        .await
        .unwrap()
        .is_empty());

    let order = ioc_buy("O-FILLS", spot, Quantity::from("0.064514173"));
    submit(&client, &cache, &order);
    let filled: Vec<_> = settled(&client, &mut rx)
        .await
        .into_iter()
        .filter_map(|e| match e {
            OrderEventAny::Filled(f) => Some(f),
            _ => None,
        })
        .collect();
    assert_eq!(filled.len(), 2);

    let calls = rpc.total_calls();
    let reports = client.generate_fill_reports(all()).await.unwrap();
    assert_eq!(reports.len(), 2);
    for (r, f) in reports.iter().zip(&filled) {
        assert_eq!(
            (
                r.account_id,
                r.instrument_id,
                r.venue_order_id,
                r.trade_id,
                r.order_side,
                r.last_qty,
                r.last_px,
            ),
            (
                f.account_id,
                f.instrument_id,
                f.venue_order_id,
                f.trade_id,
                f.order_side,
                f.last_qty,
                f.last_px,
            )
        );
        assert_eq!(
            (
                Some(r.commission),
                r.liquidity_side,
                r.client_order_id,
                r.ts_event
            ),
            (
                f.commission,
                LiquiditySide::Taker,
                Some(order.client_order_id()),
                f.ts_event
            )
        );
    }

    let ts = filled[0].ts_event;
    let v = vid(17_782_742);
    for (cmd, n) in [
        (fill_reports(Some(spot), v, Some(ts), Some(ts)), 2),
        (fill_reports(Some(perp_id()), None, None, None), 0),
        (fill_reports(None, vid(1), None, None), 0),
        (
            fill_reports(None, None, Some(UnixNanos::from(ts.as_u64() + 1)), None),
            0,
        ),
        (
            fill_reports(None, None, None, Some(UnixNanos::from(ts.as_u64() - 1))),
            0,
        ),
    ] {
        assert_eq!(client.generate_fill_reports(cmd).await.unwrap().len(), n);
    }
    assert_eq!(rpc.total_calls(), calls, "no RPC");
}

/// Spec §2.4, §4: the client keeps the newest `FILL_REPORTS_MAX` fill
/// reports. One order whose transaction carries one fill more than that:
/// every fill is an `OrderFilled`, and `generate_fill_reports` serves all
/// but the oldest.
#[tokio::test]
async fn the_fill_record_keeps_the_newest_fill_reports_max() {
    assert_eq!(FILL_REPORTS_MAX, 10_000);
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let fills = i64::try_from(FILL_REPORTS_MAX).expect("fills") + 1;
    // Each fill takes 1 000 raw units; the order is for their sum.
    let lines: Vec<SpotFillOrderReport> =
        (0..fills).map(|i| fill_report(1_000, 1_000 + i)).collect();
    let place = place_report(1_000 * fills);
    let mut reports = vec![bytemuck::bytes_of(&place)];
    reports.extend(lines.iter().map(bytemuck::bytes_of));
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&reports),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-MANY", spot, Quantity::from("0.010001000")),
    );
    let filled = settled(&client, &mut rx)
        .await
        .iter()
        .filter(|e| matches!(e, OrderEventAny::Filled(_)))
        .count();
    assert_eq!(filled, FILL_REPORTS_MAX + 1, "every fill is an event");

    let kept = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert_eq!(kept.len(), FILL_REPORTS_MAX);
    let trade_id = |i: usize| kept[i].trade_id.to_string();
    assert_eq!(trade_id(0), "0-1001", "the oldest went");
    assert_eq!(trade_id(FILL_REPORTS_MAX - 1), "0-11000", "the newest last");
}

#[tokio::test]
async fn position_reports_always_empty() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_spot_orders(&rpc, resting(0, 0)).await;
    let (client, _rx, _cache) = connected(rpc.clone()).await;
    let calls = rpc.total_calls();
    for instrument in [None, Some(spot)] {
        assert!(client
            .generate_position_status_reports(&GeneratePositionStatusReports::new(
                UUID4::new(),
                UnixNanos::default(),
                instrument,
                None,
                None,
                None,
                None,
            ))
            .await
            .unwrap()
            .is_empty());
    }
    assert_eq!(rpc.total_calls(), calls, "no RPC");
}

#[tokio::test]
async fn mass_status_after_connect_reports_nothing_resting() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_spot_orders(&rpc, resting(0, 0)).await;
    let (mut client, mut rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert_eq!(
        account_states(&drain(&mut rx)).len(),
        1,
        "connect's AccountState"
    );
    for lookback in [None, Some(60)] {
        let mass = client
            .generate_mass_status(lookback)
            .await
            .expect("mass status")
            .expect("Some");
        assert_eq!(
            (mass.client_id, mass.account_id, mass.venue),
            (exec_client_id(), account_id(), *DERIVERSE_VENUE)
        );
        assert_eq!(
            (
                mass.order_reports().len(),
                mass.fill_reports().len(),
                mass.position_reports().len()
            ),
            (0, 0, 0)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn dispose_aborts_in_flight_poll_and_empties_registry() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_send_scripts(vec![pending_script()]);
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    submit(&client, &cache, &ioc_buy("O-ABORT", spot, qty()));
    eventually(|| rpc.calls(Method::GetSignatureStatus) == 1).await;

    let handles = client.task_abort_handles();
    assert_eq!(
        handles.len(),
        IDLE_TASKS + 1,
        "the intervals and the submit's poll"
    );
    client.dispose().unwrap();
    eventually(|| handles.iter().all(AbortHandle::is_finished)).await;
    assert_eq!(client.task_count(), 0);
    assert_eq!(
        client.in_flight(),
        1,
        "the aborted poll's entry is retained"
    );

    // The poll is gone: no status read over several poll intervals.
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(rpc.calls(Method::GetSignatureStatus), 1);
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None)],
        "pending: no terminal event"
    );
}

#[tokio::test(start_paused = true)]
async fn reconnect_repolls_an_aborted_entry_to_its_row() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // Pending at the first status read; confirmed with fills at the next.
    let mut script = SendScript::confirmed(TX_SLOT, fixture_logs("tx_2m7vZAmp"));
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
    rpc.set_send_scripts(vec![script]);
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-REPOLL", spot, Quantity::from("0.064514173")),
    );
    eventually(|| rpc.calls(Method::GetSignatureStatus) == 1).await;
    client.disconnect().await.unwrap();
    assert_eq!(client.task_count(), 0);
    assert_eq!(client.in_flight(), 1, "retained across the teardown");
    assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);
    assert_eq!(rpc.calls(Method::GetTransaction), 0);

    client.connect().await.expect("reconnect");
    let v = vid(17_782_742);
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Accepted", v), ("Filled", v), ("Filled", v)]
    );
    assert_eq!(client.in_flight(), 0, "terminal");
    let signature = tx_signature(&rpc.sent()[0]);
    assert_eq!(rpc.status_calls(&signature), 2);
    assert_eq!(
        rpc.calls(Method::SendTransaction),
        1,
        "re-polled, never re-sent"
    );
}

/// Spec §1.6 step 7, Invariant 17: the poll restarted at `connect` holds no
/// bytes and sends nothing, however long its transaction stays unseen.
#[tokio::test(start_paused = true)]
async fn reconnect_repolls_without_sending_again() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // Unseen at the first read, and at the ten re-polls through 4.5 s.
    let mut script = SendScript::confirmed(TX_SLOT, fixture_logs("tx_2m7vZAmp"));
    let mut status = vec![None; 11];
    status.push(Some(confirmed_status(TX_SLOT, None)));
    script.status = Seq::of(status);
    rpc.set_send_scripts(vec![script]);
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    submit(
        &client,
        &cache,
        &ioc_buy("O-QUIET", spot, Quantity::from("0.064514173")),
    );
    eventually(|| rpc.calls(Method::GetSignatureStatus) == 1).await;
    client.disconnect().await.unwrap();
    drain(&mut rx);
    client.connect().await.expect("reconnect");
    tokio::time::sleep(Duration::from_secs(6)).await;

    let v = vid(17_782_742);
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Accepted", v), ("Filled", v), ("Filled", v)]
    );
    assert_eq!(rpc.status_calls(&tx_signature(&rpc.sent()[0])), 12);
    assert_eq!(rpc.calls(Method::SendTransaction), 1);
    assert_eq!(rpc.calls(Method::ResendTransaction), 0);
}

#[tokio::test(start_paused = true)]
async fn reconnect_skips_anomaly_entries() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut truncated = program_data_lines(&[
        bytemuck::bytes_of(&place_report(100_000_000)),
        bytemuck::bytes_of(&fill_report(60_000_000, 11)),
    ]);
    truncated.pop();
    truncated.push(LOG_TRUNCATED.to_string());
    let mut pending = SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&place_report(200_000_000))]),
    );
    pending.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
    rpc.set_send_scripts(vec![SendScript::confirmed(TX_SLOT, truncated), pending]);
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;

    submit(&client, &cache, &ioc_buy("O-ANOM", spot, qty()));
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Filled", vid(VID))
        ]
    );
    let anomaly = tx_signature(&rpc.sent()[0]);
    // Distinct quantity: identical orders sign identical transactions.
    submit(
        &client,
        &cache,
        &ioc_buy("O-PEND", spot, Quantity::from("0.200000000")),
    );
    eventually(|| rpc.sent().len() == 2 && rpc.status_calls(&tx_signature(&rpc.sent()[1])) == 1)
        .await;
    client.disconnect().await.unwrap();
    assert_eq!(client.in_flight(), 2);
    drain(&mut rx);
    let anomaly_polls = rpc.status_calls(&anomaly);

    client.connect().await.expect("reconnect");
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Accepted", vid(VID)), ("Canceled", vid(VID))],
        "the pending entry resolves"
    );
    assert_eq!(
        rpc.status_calls(&anomaly),
        anomaly_polls,
        "no status call for the anomaly entry"
    );
    assert_eq!(client.in_flight(), 1, "the anomaly entry stays retained");
}

// ── Client: resting orders, their cancel and mass cancel (spec §1.4, §1.9) ──

/// `PX` and `qty()`, raw.
const PX_RAW: i64 = 76_720_000_000;
const QTY_RAW: i64 = 100_000_000;

/// The logs of an order with `ioc = 0` that rests whole: `P` (`order_id`,
/// `side`, `QTY_RAW` at `price`) and `N`.
fn resting_logs(order_id: i64, side: u8, price: i64) -> Vec<String> {
    let place = SpotPlaceOrderReport {
        ioc: 0,
        side,
        order_id,
        price,
        ..place_report(QTY_RAW)
    };
    let new = SpotNewOrderReport {
        side,
        ..new_order_report(QTY_RAW)
    };
    program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)])
}

fn gtc(id: &str, spot: InstrumentId, side: OrderSide) -> OrderAny {
    limit(id, spot, side, qty(), TimeInForce::Gtc, NO_FLAGS)
}

/// Submit `order`, and apply its events to the cache as a node does: the
/// cached order then carries its venue order id. The events.
async fn submit_cached(
    client: &DeriverseExecutionClient,
    rx: &mut UnboundedReceiver<ExecutionEvent>,
    cache: &Rc<RefCell<Cache>>,
    order: &OrderAny,
) -> Vec<OrderEventAny> {
    submit(client, cache, order);
    let events = settled(client, rx).await;
    for e in &events {
        cache.borrow_mut().update_order(e).expect("cache event");
    }
    events
}

/// A connected client over `rpc` with one resting BUY, `O-REST` (venue order
/// `VID`, `qty()` at `PX`), cached as a node caches it. Send 0 was its
/// transaction; `scripts` answer the sends after it.
async fn with_resting_order(
    rpc: &Arc<ScriptedRpc>,
    scripts: Vec<SendScript>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let spot = spot_id().await;
    let mut all = vec![SendScript::confirmed(TX_SLOT, resting_logs(VID, 0, PX_RAW))];
    all.extend(scripts);
    rpc.set_send_scripts(all);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let order = gtc("O-REST", spot, OrderSide::Buy);
    let events = submit_cached(&client, &mut rx, &cache, &order).await;
    assert_eq!(
        shape(&events),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    (client, rx, cache)
}

/// The table once the entry `with_resting_order` leaves has gone: no entry,
/// and the `base` its submit gave instrument 0, the slot before the
/// submit's and its `N`'s `seq_no`, no read having given it since (spec
/// §1.9 Apply).
fn the_resting_entry_gone() -> OrderTable {
    OrderTable {
        base: BTreeMap::from([(0, (TX_SLOT - 1, 12))]),
        base_from_apply: BTreeSet::from([0]),
        ..OrderTable::default()
    }
}

/// The entry `with_resting_order` leaves.
fn the_resting_entry() -> BTreeMap<(u32, i64), Entry> {
    let entry = Entry {
        side: 0,
        price: PX_RAW,
        quantity: QTY_RAW,
        remaining: QTY_RAW,
    };
    BTreeMap::from([((0, VID), entry)])
}

/// Tag 13: our cancel of `order_id` on instrument 0, which left `qty` of it.
fn cancel_report(order_id: i64, qty: i64) -> SpotOrderCancelReport {
    SpotOrderCancelReport {
        tag: log_type::SPOT_ORDER_CANCEL,
        client_id: ClientId(65),
        order_id,
        qty,
        seq_no: 20,
        ..Default::default()
    }
}

/// `events` is exactly one `OrderCancelRejected`, of `cid` under instrument
/// 0's venue order id of `order_id`; its reason and the command it answers.
fn cancel_rejected(events: &[OrderEventAny], cid: &str, order_id: i64) -> (String, Option<UUID4>) {
    let [OrderEventAny::CancelRejected(r)] = events else {
        panic!("expected one CancelRejected and nothing else, got {events:?}");
    };
    assert_eq!(
        (r.strategy_id, r.client_order_id, r.venue_order_id),
        (strategy_id(), ClientOrderId::from(cid), vid(order_id))
    );
    (r.reason.to_string(), r.causation_id)
}

/// The data of the venue instruction of sent transaction `index`: the one
/// after its two compute-budget instructions.
fn sent_venue_data(rpc: &ScriptedRpc, index: usize) -> Vec<u8> {
    let ixs = sent_instructions(&rpc.sent()[index]);
    assert_eq!(ixs.len(), 3, "two compute-budget instructions, one venue's");
    assert_eq!(ixs[2].0, program_id());
    ixs[2].2.clone()
}

/// Spec §1.9 Submit and Apply: a `LIMIT` + `GTC` order goes out with
/// `ioc = 0`; what is left of it rests: `OrderAccepted`, an entry, and no
/// terminal event.
#[tokio::test]
async fn a_gtc_limit_order_rests_accepted_with_an_entry_and_no_terminal_event() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // `with_resting_order` asserts the events: Submitted, Accepted.
    let (client, _rx, _cache) = with_resting_order(&rpc, vec![]).await;
    let d = the_sent_order(&rpc).await;
    assert_eq!((d.tag, d.ioc, d.order_type, d.side), (12, 0, 0, 0));
    assert_eq!(
        (d.price, d.amount.value, d.edge_price),
        (PX_RAW, QTY_RAW, 0)
    );
    assert_eq!(client.table().entries, the_resting_entry());
    assert_eq!(client.in_flight(), 0, "the submit's entry is terminal");
}

/// Spec §1.4: post-only goes out as the venue's `MakerOnly` (`order_type =
/// 3`). At a price that would trade the venue places the order at another
/// price, the one its place report carries: the node is told with
/// `OrderUpdated`, and the entry holds that price.
#[tokio::test]
async fn a_repriced_post_only_order_is_updated_to_the_price_it_rests_at() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let placed = 76_710_000_000;
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        resting_logs(VID, 0, placed),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let flags = Flags {
        post_only: true,
        ..NO_FLAGS
    };
    let order = limit(
        "O-POST",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Gtc,
        flags,
    );
    submit(&client, &cache, &order);
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Accepted", vid(VID)),
            ("Updated", vid(VID))
        ]
    );
    let OrderEventAny::Updated(u) = &events[2] else {
        unreachable!()
    };
    assert_eq!(
        (u.client_order_id, u.price, u.quantity),
        (
            order.client_order_id(),
            Some(Price::from("76.710000000")),
            qty()
        )
    );
    let d = the_sent_order(&rpc).await;
    assert_eq!((d.ioc, d.order_type, d.price), (0, 3, PX_RAW));
    assert_eq!(client.table().entries[&(0, VID)].price, placed);
}

/// Spec §1.9 Cancel: one transaction carrying `SpotOrderCancel { side,
/// instr_id, order_id }` of the entry; applied, its tag-13 line is the
/// order's `OrderCanceled`, and the entry goes. The venue order id is read
/// from the cached order when the command carries none.
#[tokio::test]
async fn a_cancel_that_confirms_cancels_the_order_and_its_entry_goes() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, report)];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    client.cancel_order(cancel(spot, "O-REST", None)).unwrap();

    let events = settled(&client, &mut rx).await;
    assert_eq!(shape(&events), [("Canceled", vid(VID))]);
    assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-REST"));
    assert_eq!(rpc.sent().len(), 2);
    let data: SpotOrderCancelData = bytemuck::pod_read_unaligned(&sent_venue_data(&rpc, 1));
    assert_eq!(
        (data.tag, data.side, data.instr_id.0, data.order_id),
        (13, 0, 0, VID)
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Cancel: venue errors 175 (the order does not rest on that side)
/// and 212 (the client has no orders row for the instrument) of the landed
/// transaction are `OrderCancelRejected(DERIVERSE_NOT_RESTING)` under the
/// command's id. The same error of the send's simulation decides nothing
/// (spec §1.6): the bytes are sent once more, and the landed transaction
/// answers. The table moves only by an applied report (Invariant 20).
#[tokio::test(start_paused = true)]
async fn venue_errors_175_and_212_on_chain_reject_a_cancel_as_not_resting() {
    let spot = spot_id().await;
    for (code, preflight) in [(175, true), (212, true), (175, false), (212, false)] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let err = instruction_error(2, code);
        let landed = SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(err.clone()));
        let (client, mut rx, _cache) = with_resting_order(&rpc, vec![landed]).await;
        if preflight {
            rpc.push_send(Err(simulated(code)));
        }
        let command = cancel(spot, "O-REST", vid(VID));
        let command_id = command.command_id;
        client.cancel_order(command).unwrap();

        let events = settled(&client, &mut rx).await;
        assert_eq!(
            cancel_rejected(&events, "O-REST", VID),
            (DERIVERSE_NOT_RESTING.to_string(), Some(command_id)),
            "{code} preflight {preflight}"
        );
        assert_eq!(rpc.calls(Method::SendTransaction), 2);
        assert_eq!(
            rpc.calls(Method::ResendTransaction),
            u64::from(preflight),
            "{code} preflight {preflight}"
        );
        assert_eq!(client.table().entries, the_resting_entry());
        assert_eq!(client.in_flight(), 0, "terminal");
    }
}

/// The refusal of a send whose simulation ended in venue error `code`.
fn simulated(code: u32) -> SendError {
    SendError::Definitive {
        reason: format!("custom program error: {code:#x}"),
        err: Some(instruction_error(2, code)),
    }
}

/// Spec §1.6: a cancel sent on its order's acceptance, simulated on a state
/// older than the order (175, or 212 when it is the client's first there),
/// is not refused: sent again at once, the same bytes, it lands and cancels
/// the order. No event says the order does not rest.
#[tokio::test(start_paused = true)]
async fn a_cancel_simulated_on_a_state_older_than_its_order_cancels_it() {
    let spot = spot_id().await;
    for code in [175, 212] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
        let landed = SendScript::confirmed(TX_SLOT + 1, report);
        let (client, mut rx, _cache) = with_resting_order(&rpc, vec![landed]).await;
        rpc.push_send(Err(simulated(code)));
        client
            .cancel_order(cancel(spot, "O-REST", vid(VID)))
            .unwrap();

        let events = settled(&client, &mut rx).await;
        assert_eq!(shape(&events), [("Canceled", vid(VID))], "{code}");
        assert_eq!(rpc.resent(), [rpc.sent()[1].clone()], "{code}: once");
        assert!(client.table().entries.is_empty(), "{code}");
        assert_eq!(client.in_flight(), 0, "{code}: terminal");
    }
}

/// Any other error keeps its row: the endpoint's reason at preflight,
/// `DERIVERSE_PROGRAM_ERROR: <e>` on chain; and error 175 from another
/// instruction than the venue's is not `DERIVERSE_NOT_RESTING`.
#[tokio::test]
async fn any_other_error_rejects_a_cancel_with_its_reason() {
    let spot = spot_id().await;
    let verbatim = "Transaction simulation failed: custom program error: 0x84";
    let on_chain = instruction_error(1, 175);
    let rows = [
        (
            Some(SendError::Definitive {
                reason: verbatim.to_string(),
                err: Some(instruction_error(2, 132)),
            }),
            verbatim.to_string(),
        ),
        (None, format!("{DERIVERSE_PROGRAM_ERROR}: {on_chain}")),
    ];
    for (send, reason) in rows {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let landed = SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(on_chain.clone()));
        let (client, mut rx, _cache) = with_resting_order(&rpc, vec![landed]).await;
        if let Some(e) = send {
            rpc.push_send(Err(e));
        }
        client
            .cancel_order(cancel(spot, "O-REST", vid(VID)))
            .unwrap();
        let events = settled(&client, &mut rx).await;
        assert_eq!(cancel_rejected(&events, "O-REST", VID).0, reason);
        assert_eq!(client.table().entries, the_resting_entry());
        assert_eq!(client.in_flight(), 0, "terminal");
    }
}

/// Spec §1.6: a cancel whose send is refused at preflight with
/// `BlockhashNotFound` is pending, never rejected; sent again at the first
/// poll, it lands and cancels the order.
#[tokio::test(start_paused = true)]
async fn a_cancel_refused_blockhash_not_found_is_pending_and_cancels_the_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
    let mut landed = SendScript::confirmed(TX_SLOT + 1, report);
    landed.status = Seq::of([None, Some(confirmed_status(TX_SLOT + 1, None))]);
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![landed]).await;
    rpc.push_send(Err(blockhash_not_found()));
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();

    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", vid(VID))]
    );
    let sent = rpc.sent();
    assert_eq!(sent.len(), 2);
    assert_eq!(rpc.resent(), [sent[1].clone()]);
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Cancel: a cancel whose transaction expires is
/// `OrderCancelRejected(DERIVERSE_EXPIRED)`; the order still rests, and the
/// ledger entry is pruned.
#[tokio::test(start_paused = true)]
async fn an_expired_cancel_leaves_the_order_open() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![SendScript::expires()]).await;
    let command = cancel(spot, "O-REST", vid(VID));
    let command_id = command.command_id;
    client.cancel_order(command).unwrap();

    let events = settled(&client, &mut rx).await;
    assert_eq!(
        cancel_rejected(&events, "O-REST", VID),
        (DERIVERSE_EXPIRED.to_string(), Some(command_id))
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 2);
    assert_eq!(client.table().entries, the_resting_entry());
    assert_eq!(client.in_flight(), 0, "pruned");
}

/// Spec §1.9 Cancel, the pre-send row: a blockhash error is
/// `OrderCancelRejected(DERIVERSE_SUBMIT_ERROR: <e>)`, with nothing sent and
/// no ledger entry.
#[tokio::test]
async fn a_cancel_that_cannot_be_signed_is_rejected_and_nothing_is_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![]).await;
    rpc.fail_blockhash();
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    let events = settled(&client, &mut rx).await;
    let (reason, _) = cancel_rejected(&events, "O-REST", VID);
    assert!(
        reason.starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: ")),
        "{reason}"
    );
    assert!(
        reason.contains("scripted getLatestBlockhash failure"),
        "{reason}"
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 1, "the order's only");
    assert_eq!(client.in_flight(), 0);
    assert_eq!(client.table().entries, the_resting_entry());
}

/// Spec §1.9 Cancel, the `Confirmed{err: None}` row, and §1.5. Whole logs
/// with no tag-13 line, untruncated or cut after the venue's invocation
/// closed: `OrderCancelRejected(DERIVERSE_PROGRAM_ERROR: no cancel
/// report)`, terminal. Logs cut inside the venue's invocation before any
/// line, or null logs: no event, one error logged, and the ledger entry is
/// retained.
#[tokio::test]
async fn a_confirmed_cancel_without_its_report_is_rejected_or_retained() {
    let spot = spot_id().await;
    let mut whole_cut = program_data_lines(&[]);
    whole_cut.push(LOG_TRUNCATED.to_string());
    let cut = vec![
        format!("Program {PROGRAM_ID} invoke [1]"),
        LOG_TRUNCATED.to_string(),
    ];
    let rows = [
        (program_data_lines(&[]), true),
        (whole_cut, true),
        (cut, false),
        (Vec::new(), false),
    ];
    for (logs, rejected) in rows {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let scripts = vec![SendScript::confirmed(TX_SLOT + 1, logs)];
        let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
        capture_logs();
        client
            .cancel_order(cancel(spot, "O-REST", vid(VID)))
            .unwrap();
        let events = settled(&client, &mut rx).await;
        let signature = tx_signature(&rpc.sent()[1]);
        let errors = captured_logs()
            .into_iter()
            .filter(|(level, msg)| *level == log::Level::Error && msg.contains(&signature))
            .count();
        if rejected {
            assert_eq!(
                cancel_rejected(&events, "O-REST", VID).0,
                format!("{DERIVERSE_PROGRAM_ERROR}: no cancel report")
            );
            assert_eq!((client.in_flight(), errors), (0, 0), "terminal");
        } else {
            assert!(events.is_empty(), "{events:?}");
            assert_eq!((client.in_flight(), errors), (1, 1), "retained");
        }
        assert_eq!(client.table().entries, the_resting_entry());
    }
}

/// `stop`, `disconnect` and `dispose` keep the table (Invariant 20). A
/// cancel of an entry while the client is not connected is refused with no
/// RPC call.
#[tokio::test]
async fn a_cancel_while_disconnected_is_denied_and_the_table_is_kept() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache) = with_resting_order(&rpc, vec![]).await;
    client.disconnect().await.unwrap();
    assert_eq!(client.table().entries, the_resting_entry());
    let calls = rpc.total_calls();
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    let not_connected = format!("{DERIVERSE_SUBMIT_ERROR}: not connected");
    assert_eq!(
        denials(&drained_orders(&mut rx), spot),
        [
            denial("CancelDenied", "O-REST", vid(VID), &not_connected),
            denial("CancelDenied", "O-REST", vid(VID), &not_connected),
        ]
    );
    assert_eq!(rpc.total_calls(), calls, "no RPC");
    assert_eq!(client.in_flight(), 0);
}

/// Two resting orders over `rpc`: BUY `O-BUY` (venue order 700) and SELL
/// `O-SELL` (701), cached as a node caches them. Sends 0 and 1 were theirs;
/// `scripts` answer the sends after them.
async fn with_two_resting_orders(
    rpc: &Arc<ScriptedRpc>,
    scripts: Vec<SendScript>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let spot = spot_id().await;
    let mut all = vec![
        SendScript::confirmed(TX_SLOT, resting_logs(700, 0, PX_RAW)),
        SendScript::confirmed(TX_SLOT, resting_logs(701, 1, PX_RAW)),
    ];
    all.extend(scripts);
    rpc.set_send_scripts(all);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    for (id, side, order_id) in [
        ("O-BUY", OrderSide::Buy, 700),
        ("O-SELL", OrderSide::Sell, 701),
    ] {
        let events = submit_cached(&client, &mut rx, &cache, &gtc(id, spot, side)).await;
        assert_eq!(
            shape(&events),
            [("Submitted", None), ("Accepted", vid(order_id))]
        );
    }
    assert_eq!(client.table().entries.len(), 2);
    (client, rx, cache)
}

/// Spec §1.9 Cancel: `cancel_all_orders` with no side is one transaction
/// carrying `SpotMassCancel { instr_id }`; applied, each tag-17 line under
/// its tag-16 line is the `OrderCanceled` of the entry it names.
#[tokio::test]
async fn a_mass_cancel_cancels_each_entry_of_the_instrument() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: ClientId(65),
        seq_no: 30,
        ..Default::default()
    };
    let one = |order_id: i64, seq_no: i64| SpotMassCancelReport {
        tag: log_type::SPOT_MASS_CANCEL,
        order_id,
        qty: QTY_RAW,
        seq_no,
        ..Default::default()
    };
    let logs = program_data_lines(&[
        bytemuck::bytes_of(&head),
        bytemuck::bytes_of(&one(700, 31)),
        bytemuck::bytes_of(&one(701, 32)),
    ]);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, logs)];
    let (client, mut rx, _cache) = with_two_resting_orders(&rpc, scripts).await;
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();

    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [("Canceled", vid(700)), ("Canceled", vid(701))]
    );
    let cids: Vec<_> = events.iter().map(OrderEventAny::client_order_id).collect();
    assert_eq!(
        cids,
        [ClientOrderId::from("O-BUY"), ClientOrderId::from("O-SELL")]
    );
    assert_eq!(rpc.sent().len(), 3, "one transaction for both orders");
    let data: SpotMassCancelData = bytemuck::pod_read_unaligned(&sent_venue_data(&rpc, 2));
    assert_eq!((data.tag, data.instr_id.0), (15, 0));
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// A mass cancel's rows are the cancel's with every targeted entry in the
/// order's place: refused on chain, each entry gets the
/// `OrderCancelRejected`, under the command's id; the same error of its
/// send's simulation decides nothing (spec §1.6).
#[tokio::test(start_paused = true)]
async fn a_rejected_mass_cancel_rejects_the_cancel_of_each_entry() {
    let spot = spot_id().await;
    for preflight in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let err = Some(instruction_error(2, 212));
        let landed = SendScript::confirmed_err(TX_SLOT + 1, vec![], err);
        let (client, mut rx, _cache) = with_two_resting_orders(&rpc, vec![landed]).await;
        if preflight {
            rpc.push_send(Err(simulated(212)));
        }
        let command = cancel_all(spot, None);
        let command_id = command.command_id;
        client.cancel_all_orders(command).unwrap();

        let events = settled(&client, &mut rx).await;
        assert_eq!(events.len(), 2, "{events:?}");
        for (event, (cid, order_id)) in events.chunks(1).zip([("O-BUY", 700), ("O-SELL", 701)]) {
            assert_eq!(
                cancel_rejected(event, cid, order_id),
                (DERIVERSE_NOT_RESTING.to_string(), Some(command_id))
            );
        }
        assert_eq!(rpc.calls(Method::ResendTransaction), u64::from(preflight));
        assert_eq!(client.table().entries.len(), 2);
        assert_eq!(client.in_flight(), 0, "terminal");
    }
}

/// [`a_cancel_simulated_on_a_state_older_than_its_order_cancels_it`], of a
/// mass cancel.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_simulated_on_a_state_older_than_its_orders_cancels_them() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let logs = mass_cancel_logs(&[(700, QTY_RAW), (701, QTY_RAW)]);
    let landed = SendScript::confirmed(TX_SLOT + 1, logs);
    let (client, mut rx, _cache) = with_two_resting_orders(&rpc, vec![landed]).await;
    rpc.push_send(Err(simulated(212)));
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();

    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [("Canceled", vid(700)), ("Canceled", vid(701))]
    );
    assert_eq!(rpc.resent(), [rpc.sent()[2].clone()], "once");
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Cancel: `cancel_all_orders` with a side is one `cancel_order`
/// per entry of that side: one `SpotOrderCancel` transaction each.
#[tokio::test]
async fn cancel_all_with_a_side_cancels_each_entry_of_that_side() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(701, QTY_RAW))]);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, report)];
    let (client, mut rx, _cache) = with_two_resting_orders(&rpc, scripts).await;
    client
        .cancel_all_orders(cancel_all(spot, Some(OrderSide::Sell)))
        .unwrap();

    let events = settled(&client, &mut rx).await;
    assert_eq!(shape(&events), [("Canceled", vid(701))]);
    assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-SELL"));
    assert_eq!(rpc.sent().len(), 3);
    let data: SpotOrderCancelData = bytemuck::pod_read_unaligned(&sent_venue_data(&rpc, 2));
    assert_eq!(
        (data.tag, data.side, data.instr_id.0, data.order_id),
        (13, 1, 0, 701)
    );
    let left: Vec<_> = client.table().entries.into_keys().collect();
    assert_eq!(left, [(0, 700)]);
}

/// Spec §1.9 Apply: one line may be a taker fill of the submit's order and a
/// maker fill of an entry: our own IOC matched our own resting order. The
/// maker fill names the entry's order, its trade id ends in `-M`, and the
/// rebate is a negative commission.
#[tokio::test]
async fn an_own_order_matched_against_an_own_resting_order_fills_both() {
    let primary = venue_ctx().await.client_primary.to_string();
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The ClientPrimary account: `c` = 65, the client of the reports below.
    rpc.set_account(
        &primary,
        &[100],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 12_340_000)]),
    );
    // The IOC's lines follow the resting order's, whose `N` is at 12.
    let place = SpotPlaceOrderReport {
        order_id: 702,
        seq_no: 13,
        ..place_report(QTY_RAW)
    };
    let fill = SpotFillOrderReport {
        client_id: ClientId(65),
        order_id: 701,
        rebates: 30,
        ..fill_report(QTY_RAW, 14)
    };
    let logs = program_data_lines(&[
        bytemuck::bytes_of(&place),
        bytemuck::bytes_of(&fill),
        bytemuck::bytes_of(&fees_report(300)),
    ]);
    rpc.set_send_scripts(vec![
        SendScript::confirmed(TX_SLOT, resting_logs(701, 1, PX_RAW)),
        SendScript::confirmed(TX_SLOT + 1, logs),
    ]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit_cached(
        &client,
        &mut rx,
        &cache,
        &gtc("O-ASK", spot, OrderSide::Sell),
    )
    .await;
    submit(&client, &cache, &ioc_buy("O-BUY", spot, qty()));

    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Accepted", vid(702)),
            ("Filled", vid(702)),
            ("Filled", vid(701))
        ]
    );
    let maker = (
        "0-14-M".to_string(),
        "0.100000000".to_string(),
        "76.720000000".to_string(),
        "-0.00003000 USDC".to_string(),
        LiquiditySide::Maker,
        "USDC".to_string(),
    );
    assert_eq!(
        fills_shown(&events),
        [
            taker_usdc("0-14", "0.100000000", "76.720000000", "0.00030000 USDC"),
            maker
        ]
    );
    let OrderEventAny::Filled(f) = &events[3] else {
        unreachable!()
    };
    assert_eq!(
        (f.client_order_id, f.order_side),
        (ClientOrderId::from("O-ASK"), OrderSide::Sell)
    );
    assert!(client.table().entries.is_empty(), "the entry is filled");
    let reports = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    let sides: Vec<_> = reports
        .iter()
        .map(|r| (r.venue_order_id, r.order_side, r.liquidity_side))
        .collect();
    assert_eq!(
        sides,
        [
            (vid(702).unwrap(), OrderSide::Buy, LiquiditySide::Taker),
            (vid(701).unwrap(), OrderSide::Sell, LiquiditySide::Maker),
        ]
    );
}

/// The wire price is the order's `Price` in raw `DF` units by integer
/// arithmetic (spec §1.4): 2^53 + 1, which no `f64` holds, is sent exact.
#[tokio::test]
async fn a_limit_price_above_2_pow_53_raw_is_sent_exact() {
    let raw: i64 = (1 << 53) + 1;
    assert_eq!(raw, 9_007_199_254_740_993);
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, _rx, cache) = connected(rpc.clone()).await;
    let order = limit_at(
        "O-BIG",
        spot,
        OrderSide::Buy,
        qty(),
        Price::from("9007199.254740993"),
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    assert_eq!(the_sent_order(&rpc).await.price, raw);
}

/// Spec §1.4: the cache holding the order's instrument as anything but a
/// `CurrencyPair` is a DENIED row, whatever the directory holds under that
/// id.
#[tokio::test]
async fn an_instrument_cached_as_anything_but_a_currency_pair_is_denied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    // A perpetual contract under the directory's spot id.
    let perp = PerpetualContract::builder()
        .instrument_id(spot)
        .raw_symbol(Symbol::from("WSOL-USDC"))
        .underlying(Symbol::from("WSOL").inner())
        .asset_class(AssetClass::Cryptocurrency)
        .quote_currency(Currency::USDC())
        .settlement_currency(Currency::USDC())
        .is_inverse(false)
        .price_precision(9)
        .size_precision(9)
        .price_increment(Price::from("0.000000001"))
        .size_increment(Quantity::from("0.000000001"))
        .ts_event(UnixNanos::default())
        .ts_init(UnixNanos::default())
        .build()
        .expect("perpetual contract");
    cache
        .borrow_mut()
        .add_instrument(InstrumentAny::PerpetualContract(perp))
        .expect("cache instrument");
    let order = ioc_buy("O-NOT-SPOT", spot, qty());
    submit(&client, &cache, &order);
    assert_eq!(
        denied_reason(&order_events(&mut rx, 1).await, order.client_order_id()),
        "VALIDATION_FAILED: not a spot instrument"
    );
    assert_nothing_sent(&rpc);
    assert_eq!(client.in_flight(), 0);
}

/// Spec Invariant 17: a cancel's retained ledger entry is re-polled at the
/// next `connect`, and its outcome resolves by the cancel's rows.
#[tokio::test(start_paused = true)]
async fn reconnect_repolls_a_pending_cancel_to_its_row() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // Pending at the first status read; confirmed with its report at the next.
    let report = program_data_lines(&[bytemuck::bytes_of(&cancel_report(VID, QTY_RAW))]);
    let mut script = SendScript::confirmed(TX_SLOT + 1, report);
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT + 1, None))]);
    let (mut client, mut rx, _cache) = with_resting_order(&rpc, vec![script]).await;
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    eventually(|| rpc.sent().len() == 2 && rpc.status_calls(&tx_signature(&rpc.sent()[1])) == 1)
        .await;
    client.disconnect().await.unwrap();
    assert_eq!(client.in_flight(), 1, "retained across the teardown");
    assert!(drained_orders(&mut rx).is_empty(), "pending: no event");

    client.connect().await.expect("reconnect");
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", vid(VID))]
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
    assert_eq!(
        rpc.calls(Method::SendTransaction),
        2,
        "re-polled, never re-sent"
    );
}

/// Spec §1.9 Apply: a line of a mass cancel of the ledger that names no
/// entry is the cancel of the order the cache holds open under that venue
/// order id. The client holds nothing of that order to compare with what
/// the line left, so it sends the order's `OrderStatusReport`, `CANCELED`,
/// with `filled_qty` = the cached order's quantity less the line's `qty`,
/// and the node books what it has not: here nothing, the line having left
/// the whole quantity. A `qty` above the order's quantity, and a cached
/// order whose quantity is unknown (no spot instrument of the directory),
/// are one error each and the plain `OrderCanceled`. With no cached order
/// there is no event, and one error. An entry's line is the entry's.
#[tokio::test]
async fn a_mass_cancel_line_naming_a_cached_order_that_is_no_entry_sends_that_order_s_report() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let scripts = vec![SendScript::confirmed(
        TX_SLOT + 1,
        mass_cancel_logs(&[
            (700, QTY_RAW),
            (701, QTY_RAW),
            (705, QTY_RAW),
            (707, 2 * QTY_RAW),
            (708, QTY_RAW),
            (706, QTY_RAW),
        ]),
    )];
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, scripts).await;
    // Open in the cache, each of 0.1, and no entry of the table: 705 and
    // 707 on the spot instrument, 708 on one the directory does not hold.
    // Nothing is known of 706.
    cache_open(&cache, &gtc("O-EXT", spot, OrderSide::Sell), 705);
    cache_open(&cache, &gtc("O-OVER", spot, OrderSide::Buy), 707);
    cache_open(&cache, &gtc("O-PERP", perp_id(), OrderSide::Buy), 708);
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| rpc.sent().len() == 3 && client.task_count() == IDLE_TASKS).await;

    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(
        shape(&events),
        [
            ("Canceled", vid(700)),
            ("Canceled", vid(701)),
            ("Canceled", vid(707)),
            ("Canceled", vid(708)),
        ]
    );
    let named: Vec<_> = events
        .iter()
        .map(|e| e.client_order_id().to_string())
        .collect();
    assert_eq!(named, ["O-BUY", "O-SELL", "O-OVER", "O-PERP"]);
    assert_eq!(reports.len(), 1, "{reports:?}");
    let r = &reports[0];
    assert_eq!(
        report_shown(r),
        (
            "0-705".to_string(),
            Some("O-EXT".to_string()),
            OrderStatus::Canceled,
            "0.100000000".to_string(),
            "0.000000000".to_string()
        )
    );
    assert_eq!(
        (r.instrument_id, r.order_side, r.price, r.avg_px),
        (spot, Some(OrderSide::Sell), None, None)
    );
    assert_eq!(
        (r.order_type, r.time_in_force),
        (nautilus_model::enums::OrderType::Limit, TimeInForce::Gtc)
    );
    let errors = errors_naming_sent(&rpc, 2);
    assert_eq!(errors.len(), 3, "{errors:?}");
    for (error, order_id) in errors.iter().zip(["0-707", "0-708", "0-706"]) {
        assert!(error.contains(order_id), "{error}");
    }
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// The order such a line names can be one whose fills the client did not
/// follow. A submit on the anomaly row gave `OrderAccepted` and its taker
/// fill of 0.05, and made no entry: 0.15 of its 0.2 rests, untracked. A
/// mass cancel then takes it off, and its line leaves 0.12: 0.03 was filled
/// in between. The order's report is `CANCELED` with 0.08 filled, the whole
/// of what was filled, of which the node has booked the 0.05; no
/// `OrderCanceled` is emitted for it. The entry beside it is cancelled by
/// its own line, as an entry is.
#[tokio::test]
async fn a_mass_cancel_of_an_order_on_the_anomaly_row_reports_what_its_line_left() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let place = SpotPlaceOrderReport {
        ioc: 0,
        order_id: 702,
        ..place_report(2 * QTY_RAW)
    };
    let mut cut = program_data_lines(&[
        bytemuck::bytes_of(&place),
        bytemuck::bytes_of(&fill_report(50_000_000, 11)),
    ]);
    cut.pop();
    cut.push(LOG_TRUNCATED.to_string());
    let mass = mass_cancel_logs(&[(VID, QTY_RAW), (702, 120_000_000)]);
    let scripts = vec![
        SendScript::confirmed(TX_SLOT + 1, cut),
        SendScript::confirmed(TX_SLOT + 2, mass),
    ];
    let (client, mut rx, cache) = with_resting_order(&rpc, scripts).await;
    let order = limit(
        "O-ANOM",
        spot,
        OrderSide::Buy,
        Quantity::from("0.200000000"),
        TimeInForce::Gtc,
        NO_FLAGS,
    );
    let events = submit_cached(&client, &mut rx, &cache, &order).await;
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Accepted", vid(702)),
            ("Filled", vid(702))
        ]
    );
    assert_eq!(client.in_flight(), 1, "retained on its anomaly row");
    assert_eq!(client.table().entries, the_resting_entry(), "and no entry");

    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| rpc.sent().len() == 3 && client.task_count() == IDLE_TASKS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(shape(&events), [("Canceled", vid(VID))]);
    assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-REST"));
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(
        report_shown(&reports[0]),
        canceled_report(702, Some("O-ANOM"), "0.200000000", "0.080000000")
    );
    assert_eq!(
        (
            reports[0].instrument_id,
            reports[0].order_side,
            reports[0].price
        ),
        (spot, Some(OrderSide::Buy), None)
    );
    assert_eq!(errors_naming_sent(&rpc, 2), Vec::<String>::new());
    assert!(client.table().entries.is_empty());
}

/// The logs of our mass cancel of instrument 0 that took `orders` off the
/// book: its tag-16 line, then one tag-17 line each, `(order_id, qty)`, the
/// `qty` what was left of the order.
fn mass_cancel_logs(orders: &[(i64, i64)]) -> Vec<String> {
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: ClientId(65),
        seq_no: 30,
        ..Default::default()
    };
    let lines: Vec<SpotMassCancelReport> = orders
        .iter()
        .map(|&(order_id, qty)| SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            order_id,
            qty,
            seq_no: 31,
            ..Default::default()
        })
        .collect();
    let mut reports = vec![bytemuck::bytes_of(&head)];
    reports.extend(lines.iter().map(bytemuck::bytes_of));
    program_data_lines(&reports)
}

/// The error records this thread logged that name sent transaction `index`.
fn errors_naming_sent(rpc: &ScriptedRpc, index: usize) -> Vec<String> {
    let signature = tx_signature(&rpc.sent()[index]);
    captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Error && msg.contains(&signature))
        .map(|(_, msg)| msg)
        .collect()
}

/// A connected client over `rpc` whose mass cancel was applied before the
/// submit of an order it took off the book: each transaction is confirmed by
/// its own poll, and the submit's transaction read lags its status. `O-REST`
/// (venue order `VID`, send 0) rested and is canceled. `O-LATE` (venue order
/// 701, send 1) is submitted and confirmed; its transaction was not readable
/// at its first read and is not applied, and its next read returns its place
/// and new-order reports. The mass cancel (send 2), sent just after it,
/// landed after it and named both orders; its first poll comes between the
/// two reads of `O-LATE`'s.
async fn with_a_mass_cancel_applied_before_a_submit(
    rpc: &Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let spot = spot_id().await;
    let late_raw = 2 * QTY_RAW;
    let place = SpotPlaceOrderReport {
        ioc: 0,
        order_id: 701,
        ..place_report(late_raw)
    };
    let new = new_order_report(late_raw);
    let late_logs = program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)]);
    let mut late = SendScript::confirmed(TX_SLOT + 1, Vec::new());
    let count = venue_invocations(&late_logs);
    late.transaction = Seq::of([None, Some((TX_SLOT + 1, None, late_logs, count))]);
    let mass = SendScript::confirmed(
        TX_SLOT + 2,
        mass_cancel_logs(&[(VID, QTY_RAW), (701, late_raw)]),
    );
    let (client, mut rx, cache) = with_resting_order(rpc, vec![late, mass]).await;

    // Twice `O-REST`'s quantity: identical orders sign identical transactions.
    let order = limit(
        "O-LATE",
        spot,
        OrderSide::Buy,
        Quantity::from("0.200000000"),
        TimeInForce::Gtc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    eventually(|| rpc.sent().len() == 2).await;
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    let events = order_events(&mut rx, 2).await;
    assert_eq!(
        shape(&events),
        [("Submitted", None), ("Canceled", vid(VID))],
        "the mass cancel is applied first"
    );
    // `O-REST`'s read, the late order's first one, which is empty, and the
    // mass cancel's.
    assert_eq!(rpc.calls(Method::GetTransaction), 3);
    assert_eq!(events[1].client_order_id(), ClientOrderId::from("O-REST"));
    (client, rx, cache)
}

/// `events` is `O-LATE`'s `OrderAccepted` then `OrderCanceled`, both under
/// venue order 701.
fn assert_late_order_accepted_then_canceled(events: &[OrderEventAny]) {
    assert_eq!(
        shape(events),
        [("Accepted", vid(701)), ("Canceled", vid(701))]
    );
    for e in events {
        assert_eq!(e.client_order_id(), ClientOrderId::from("O-LATE"));
    }
}

/// Spec §1.9 Apply, with two confirmations out of order: a mass cancel is
/// applied before the submit of an order it took off the book, and its line
/// names no entry then. The submit, applied after it, is `OrderAccepted`
/// then `OrderCanceled` and makes no entry; a later cancel of the order is
/// denied, with nothing sent.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_applied_before_the_submit_it_cancels_cancels_that_order_when_applied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_mass_cancel_applied_before_a_submit(&rpc).await;

    assert_late_order_accepted_then_canceled(&settled(&client, &mut rx).await);
    assert_eq!(client.table(), the_resting_entry_gone());
    assert_eq!(client.in_flight(), 0, "terminal");

    client
        .cancel_order(cancel(spot, "O-LATE", vid(701)))
        .unwrap();
    assert_eq!(
        denials(&drained_orders(&mut rx), spot),
        [denial(
            "CancelDenied",
            "O-LATE",
            vid(701),
            DERIVERSE_NOT_RESTING
        )]
    );
    assert_eq!(rpc.sent().len(), 3, "nothing is sent for it");
}

/// The same two confirmations with the client disconnected and connected
/// again between them. The order the mass cancel named stays held with the
/// table, and the submit, polled again at `connect`, is `OrderAccepted` then
/// `OrderCanceled` and makes no entry.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_applied_before_a_submit_cancels_its_order_across_a_reconnect() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache) = with_a_mass_cancel_applied_before_a_submit(&rpc).await;
    client.disconnect().await.unwrap();
    assert_eq!(client.in_flight(), 1, "the submit's entry is retained");
    // `O-REST`'s read, the late order's empty one, the mass cancel's.
    assert_eq!(rpc.calls(Method::GetTransaction), 3);
    assert!(
        drained_orders(&mut rx).is_empty(),
        "the submit is not applied"
    );

    client.connect().await.expect("reconnect");
    assert_late_order_accepted_then_canceled(&settled(&client, &mut rx).await);
    assert_eq!(client.table(), the_resting_entry_gone());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// An order a mass cancel's line names is held for the submit that may have
/// placed it only when the line had no order to name, and while a submit on
/// its instrument is not applied yet. A disconnect and a `connect` keep it:
/// that submit is polled again.
#[tokio::test(start_paused = true)]
async fn an_order_a_mass_cancel_names_ahead_of_its_submit_stays_held_across_a_reconnect() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mass = SendScript::confirmed(
        TX_SLOT + 1,
        mass_cancel_logs(&[
            (700, QTY_RAW),
            (701, QTY_RAW),
            (705, QTY_RAW),
            (706, QTY_RAW),
        ]),
    );
    let (mut client, mut rx, cache) =
        with_two_resting_orders(&rpc, vec![pending_script(), mass]).await;
    // Open in the cache under venue order 705, and no entry of the table.
    cache_open(&cache, &gtc("O-EXT", spot, OrderSide::Buy), 705);
    // Send 2: a submit on the instrument, sent and never confirmed.
    let pending = ioc_buy("O-PEND", spot, Quantity::from("0.200000000"));
    submit(&client, &cache, &pending);
    eventually(|| rpc.sent().len() == 3).await;
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();

    eventually(|| rpc.sent().len() == 4 && client.task_count() == IDLE_TASKS + 1).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Canceled", vid(700)),
            ("Canceled", vid(701)),
        ]
    );
    // 705 had a cached order to name: its report, with nothing filled. 706
    // had none, and `O-PEND` may be the one that placed it.
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-705".to_string(),
            Some("O-EXT".to_string()),
            OrderStatus::Canceled,
            "0.100000000".to_string(),
            "0.000000000".to_string()
        )
    );
    let held = BTreeMap::from([((0, 706), (QTY_RAW, 31))]);
    assert_eq!(client.table().canceled, held);
    assert_eq!(errors_naming_sent(&rpc, 3), Vec::<String>::new());

    client.disconnect().await.unwrap();
    client.connect().await.expect("reconnect");
    assert_eq!(client.in_flight(), 1, "`O-PEND` is still pending");
    assert_eq!(client.table().canceled, held);
}

/// Script a second spot instrument on `rpc`'s venue: instrument 1 trades
/// token 3 (a mint of its own, `decimals` dp) against USDC. Its NT id.
async fn second_spot_instrument(rpc: &ScriptedRpc, decimals: u32) -> InstrumentId {
    let mint = Pubkey::new_from_array([42u8; 32]);
    rpc.set_token(3, &mint, &Pubkey::default(), decimals);
    let instr0 = instr_snapshot_with_tob(1, 2);
    let mut instr1 = instr0.clone();
    let at = offset_of!(InstrAccountHeader, asset_mint);
    instr1[at..at + 32].copy_from_slice(mint.as_ref());
    for (at, value) in [
        (offset_of!(InstrAccountHeader, instr_id), 1u32),
        (offset_of!(InstrAccountHeader, asset_token_id), 3),
        (
            offset_of!(InstrAccountHeader, asset_token_decs_count),
            decimals,
        ),
    ] {
        instr1[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }
    let instr1_account = Pubkey::new_from_array([41u8; 32]).to_string();
    rpc.set_program_accounts(
        DrvAccountType::Instr as u32,
        vec![(instr0_pubkey(), instr0), (instr1_account, instr1)],
    );
    let dir = resolve_directory(rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("directory");
    instrument_from_meta(&dir.instruments[&1], &dir, UnixNanos::default())
        .expect("instrument 1")
        .0
}

/// A submit on another instrument cannot have placed the order a mass
/// cancel's line names. With no submit on the line's own instrument waiting
/// to be applied the order is not held, and the line is one error.
#[tokio::test(start_paused = true)]
async fn a_submit_pending_on_another_instrument_holds_no_order_of_a_mass_cancel() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let other = second_spot_instrument(&rpc, 9).await;

    let mass = SendScript::confirmed(
        TX_SLOT + 1,
        mass_cancel_logs(&[(VID, QTY_RAW), (706, QTY_RAW)]),
    );
    let (client, mut rx, cache) = with_resting_order(&rpc, vec![pending_script(), mass]).await;
    // Send 1: a submit on instrument 1, sent and never confirmed.
    submit(&client, &cache, &ioc_buy("O-OTHER", other, qty()));
    eventually(|| rpc.sent().len() == 2).await;
    assert_eq!(sent_new_spot_order(&rpc.sent()[1]).instr_id.0, 1);
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();

    let events = order_events(&mut rx, 2).await;
    assert_eq!(
        shape(&events),
        [("Submitted", None), ("Canceled", vid(VID))]
    );
    assert_eq!(client.table(), the_resting_entry_gone());
    let errors = errors_naming_sent(&rpc, 2);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("706"), "{}", errors[0]);
}

/// Spec §1.9 Apply: the report of a cached order that is no entry states
/// the order's quantity in the units of the instrument its venue order id
/// names. A cached open order of another spot instrument under that id has
/// a known quantity, in its own instrument's units (here 6 decimals, where
/// instrument 0 has 9), and the line left less than that number: the report
/// would state a thousandth of the order. It is not sent: one error that
/// names both instruments, and the plain `OrderCanceled` in its place.
#[tokio::test]
async fn a_cancel_line_naming_a_cached_order_of_another_spot_instrument_sends_no_report() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let other = second_spot_instrument(&rpc, 6).await;
    let mass = SendScript::confirmed(
        TX_SLOT + 1,
        mass_cancel_logs(&[(VID, QTY_RAW), (709, 40_000)]),
    );
    let (client, mut rx, cache) = with_resting_order(&rpc, vec![mass]).await;
    // Open in the cache under instrument 0's venue order id of 709: an
    // order of instrument 1 for 0.1, which is 100 000 of its raw units.
    cache_open(&cache, &gtc("O-OTHER", other, OrderSide::Buy), 709);
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| rpc.sent().len() == 2 && client.task_count() == IDLE_TASKS).await;

    let (reports, events) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        shape(&events),
        [("Canceled", vid(VID)), ("Canceled", vid(709))]
    );
    assert_eq!(
        (events[1].client_order_id(), events[1].instrument_id()),
        (ClientOrderId::from("O-OTHER"), other)
    );
    let errors = errors_naming_sent(&rpc, 1);
    assert_eq!(errors.len(), 1, "{errors:?}");
    let reason = format!("the cached order is of {other}, not of {spot}");
    assert!(
        errors[0].contains("0-709") && errors[0].contains(&reason),
        "{}",
        errors[0]
    );
}

/// An order held for a submit that did not place it goes when that submit
/// is applied and leaves none on the instrument to be applied, whichever row
/// the submit takes: here the anomaly row, which retains its ledger entry.
#[tokio::test(start_paused = true)]
async fn an_order_held_for_a_submit_that_did_not_place_it_goes_when_that_submit_is_applied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // Send 1, an IOC (venue order 702): confirmed at its first status read,
    // its transaction readable at the second read, its logs cut after the
    // place report.
    let place = SpotPlaceOrderReport {
        order_id: 702,
        ..place_report(2 * QTY_RAW)
    };
    let mut cut = program_data_lines(&[bytemuck::bytes_of(&place)]);
    cut.pop();
    cut.push(LOG_TRUNCATED.to_string());
    let mut late = SendScript::confirmed(TX_SLOT + 1, Vec::new());
    let count = venue_invocations(&cut);
    late.transaction = Seq::of([None, Some((TX_SLOT + 1, None, cut, count))]);
    // Send 2, the mass cancel, sent just after send 1, its first poll
    // between send 1's two reads: order 706 is no order of this client.
    let mass = SendScript::confirmed(
        TX_SLOT + 2,
        mass_cancel_logs(&[(VID, QTY_RAW), (706, QTY_RAW)]),
    );
    let (client, mut rx, cache) = with_resting_order(&rpc, vec![late, mass]).await;
    let order = ioc_buy("O-CUT", spot, Quantity::from("0.200000000"));
    submit(&client, &cache, &order);
    eventually(|| rpc.sent().len() == 2).await;
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    let events = order_events(&mut rx, 2).await;
    assert_eq!(
        shape(&events),
        [("Submitted", None), ("Canceled", vid(VID))]
    );
    // `O-REST`'s read, send 1's first one, which is empty, and the mass
    // cancel's.
    assert_eq!(rpc.calls(Method::GetTransaction), 3);
    assert_eq!(
        client.table().canceled,
        BTreeMap::from([((0, 706), (QTY_RAW, 31))])
    );
    assert_eq!(errors_naming_sent(&rpc, 2), Vec::<String>::new());

    let events = settled(&client, &mut rx).await;
    assert_eq!(shape(&events), [("Accepted", vid(702))]);
    assert_eq!(client.in_flight(), 1, "retained on its anomaly row");
    assert_eq!(client.table(), the_resting_entry_gone());
}

// ── Client: the order-state read, the table at connect (spec §1.8, §1.9 Read) ──

/// The six accounts of an order-state read of instrument 0, as asked.
async fn order_state_accounts() -> Vec<String> {
    let ctx = venue_ctx().await;
    let infos = spot_client_infos_address(&ctx.dir, &ctx.dir.instruments[&0]).to_string();
    let [bids, asks, lines] = order_account_addresses();
    vec![
        ctx.client_primary.to_string(),
        instr0_pubkey(),
        infos,
        bids,
        asks,
        lines,
    ]
}

async fn primary_address() -> String {
    venue_ctx().await.client_primary.to_string()
}

fn entry(side: u8, price: i64, quantity: i64, remaining: i64) -> Entry {
    Entry {
        side,
        price,
        quantity,
        remaining,
    }
}

/// The order-status reports already in `rx`, sent alone or with the fills
/// the client recorded of the order, and its order events.
fn drained_reports(
    rx: &mut UnboundedReceiver<ExecutionEvent>,
) -> (Vec<OrderStatusReport>, Vec<OrderEventAny>) {
    let (mut reports, mut orders) = (Vec::new(), Vec::new());
    for e in drain(rx) {
        match e {
            ExecutionEvent::Report(
                ExecutionReport::Order(r) | ExecutionReport::OrderWithFills(r, _),
            ) => reports.push(*r),
            ExecutionEvent::Order(o) => orders.push(o),
            _ => {}
        }
    }
    (reports, orders)
}

/// `(venue_order_id, client_order_id, status, quantity, filled_qty)` of a
/// report, as displayed.
fn report_shown(r: &OrderStatusReport) -> (String, Option<String>, OrderStatus, String, String) {
    (
        r.venue_order_id.to_string(),
        r.client_order_id.map(|c| c.to_string()),
        r.order_status,
        r.quantity.to_string(),
        r.filled_qty.to_string(),
    )
}

/// Spec §1.9 Read: a `connect` with an empty table takes the order-state
/// read as the table. One `getMultipleAccounts` of the ClientPrimary account
/// and the instrument's five accounts; each order of the read becomes an
/// entry, its quantity the cached order's of that venue order id when the
/// cache holds one at least as large as what remains, else what remains;
/// `base` is the read's slot and the instrument's sequence head.
#[tokio::test]
async fn a_connect_with_an_empty_table_takes_the_orders_on_chain_as_its_table() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state(
        &rpc,
        &primary_address().await,
        900,
        5_000,
        &[
            (700, 0, 60_000_000, PX_RAW),
            (701, 1, QTY_RAW, 77_000_000_000),
            (702, 1, 2 * QTY_RAW, 78_000_000_000),
        ],
    );
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    // The cache holds an order of 0.1 under venue order 700, of which 0.06
    // rests, and one of 0.1 under 702, of which 0.2 rests.
    cache_open(&cache, &gtc("O-700", spot, OrderSide::Buy), 700);
    cache_open(&cache, &gtc("O-702", spot, OrderSide::Sell), 702);
    client.connect().await.expect("connect");

    // After the directory's token read, the account-state read's two
    // rounds, then the order-state read.
    let accounts = order_state_accounts().await;
    let (primary, infos) = (accounts[0].clone(), accounts[2].clone());
    assert_eq!(
        rpc.multi_calls()[1..],
        [vec![primary.clone()], vec![primary, infos], accounts]
    );
    let table = client.table();
    assert_eq!(
        table.entries,
        BTreeMap::from([
            ((0, 700), entry(0, PX_RAW, QTY_RAW, 60_000_000)),
            ((0, 701), entry(1, 77_000_000_000, QTY_RAW, QTY_RAW)),
            ((0, 702), entry(1, 78_000_000_000, 2 * QTY_RAW, 2 * QTY_RAW)),
        ])
    );
    assert_eq!(table.base, BTreeMap::from([(0, (900, 5_000))]));
    assert!(drained_orders(&mut rx).is_empty(), "the read emits nothing");
    assert_eq!(client.task_count(), IDLE_TASKS);
}

/// Spec §1.9 Read: a read that fails at `connect` is `connect`'s `Err`: the
/// client is not connected and has started no task. An RPC failure, an
/// orders account the walk runs off, and an instrument account that is not
/// there.
#[tokio::test]
async fn an_order_state_read_that_fails_at_connect_is_connect_s_err() {
    let primary = primary_address().await;
    let scripted = || {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        script_order_state(&rpc, &primary, 900, 5_000, &[(700, 0, QTY_RAW, PX_RAW)]);
        rpc
    };
    let [bids, _, _] = order_account_addresses();
    for (case, break_it) in [
        (
            "rpc",
            &(|rpc: &ScriptedRpc| rpc.set_account_info_failure(&instr0_pubkey(), true))
                as &dyn Fn(&ScriptedRpc),
        ),
        ("walk", &|rpc: &ScriptedRpc| {
            rpc.set_account(&bids, &[900], vec![0; 24]);
        }),
    ] {
        let rpc = scripted();
        break_it(&rpc);
        let (mut client, mut rx, _cache) = test_client(rpc.clone());
        let err = client.connect().await.expect_err(case);
        assert!(!client.is_connected(), "{case}: {err:#}");
        assert_eq!(client.task_count(), 0, "{case}");
        assert_eq!(client.table(), OrderTable::default(), "{case}");
        assert_eq!(rpc.order_state_reads(), 1, "{case}");
        // The account-state read came first, and was emitted.
        assert_eq!(account_states(&drain(&mut rx)).len(), 1, "{case}");
    }
    // The control: the same script connects.
    let (mut client, _rx, _cache) = test_client(scripted());
    client.connect().await.expect("connect");
}

/// Spec §1.9 Read: the read is of each directory instrument that has an
/// entry, or a `SpotOrders` row in the ClientPrimary account last read. With
/// neither, `connect` reads no order state.
#[tokio::test]
async fn connect_reads_no_order_state_without_an_entry_or_a_spot_orders_row() {
    let primary = primary_address().await;
    // No ClientPrimary account.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (_client, _rx, _cache) = connected(rpc.clone()).await;
    assert_eq!(rpc.order_state_reads(), 0);
    // An account with a token row only.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.set_account(
        &primary,
        &[100],
        client_primary_bytes(&[token_row(USDC_TOKEN_ID, 12_340_000)]),
    );
    let (client, _rx, _cache) = connected(rpc.clone()).await;
    assert_eq!(rpc.order_state_reads(), 0);
    assert_eq!(client.table(), OrderTable::default());
}

/// Spec §1.9 Read: after `connect`'s, one read every
/// `order_state_interval_secs` (0 is read as 1) of each instrument with an
/// entry or a `SpotOrders` row. A read that fails is logged at `error` and
/// skipped: the next interval reads again.
#[tokio::test(start_paused = true)]
async fn the_order_state_is_read_every_interval() {
    let primary = primary_address().await;
    for (secs, period) in [(5, 5), (0, 1)] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        script_order_state_row_kept(&rpc, &primary, 900, 5_000, &[]);
        let config = DeriverseExecClientConfig {
            order_state_interval_secs: secs,
            ..Default::default()
        };
        let (mut client, _rx, _cache) = test_client_with(rpc.clone(), config);
        client.connect().await.expect("connect");
        assert_eq!(rpc.order_state_reads(), 1, "connect's read");
        let reads = || rpc.order_state_reads();
        tokio::time::sleep(Duration::from_millis(period * 1_000 - 100)).await;
        assert_eq!(reads(), 1, "none before the interval ({secs})");
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(reads(), 2, "one at the interval ({secs})");

        capture_logs();
        rpc.fail_multiple_accounts(true);
        tokio::time::sleep(Duration::from_secs(period)).await;
        assert_eq!(reads(), 3);
        let errors: Vec<String> = captured_logs()
            .into_iter()
            .filter(|(level, _)| *level == log::Level::Error)
            .map(|(_, msg)| msg)
            .collect();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(errors[0].contains("order-state read"), "{}", errors[0]);
        rpc.fail_multiple_accounts(false);
        tokio::time::sleep(Duration::from_secs(period)).await;
        assert_eq!(reads(), 4, "the next interval reads again");
        assert!(client.is_connected());

        client.disconnect().await.unwrap();
        tokio::time::sleep(Duration::from_secs(3 * period)).await;
        assert_eq!(reads(), 4, "no read after disconnect");
    }
}

/// Spec Invariant 20: `disconnect` keeps the table, and a later `connect`
/// with a table that is not empty does not take its read as the table.
#[tokio::test]
async fn a_connect_with_a_table_keeps_it() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state(&rpc, &primary, 900, 5_000, &[(700, 0, QTY_RAW, PX_RAW)]);
    let (mut client, _rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    let table = client.table();
    assert_eq!(table.entries.len(), 1);
    client.disconnect().await.unwrap();
    assert_eq!(client.table(), table);

    // The chain moved on while the client was away.
    script_order_state(&rpc, &primary, 950, 5_100, &[(705, 1, QTY_RAW, PX_RAW)]);
    client.connect().await.expect("reconnect");
    assert_eq!(rpc.order_state_reads(), 2, "read at connect");
    assert_eq!(client.table(), table, "settled like any read, not replaced");
}

/// The cancel of entry 700 (send `index`), confirmed with its tag-13 line.
fn cancel_script() -> SendScript {
    SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&cancel_report(700, 60_000_000))]),
    )
}

/// A connected client whose table holds bid 700 (0.1 at `PX`, 0.06
/// remaining) from the read at `connect`; `prepare` runs on its cache
/// before `connect`.
async fn with_an_order_on_chain(
    rpc: &Arc<ScriptedRpc>,
    prepare: impl FnOnce(&Rc<RefCell<Cache>>),
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    script_order_state(
        rpc,
        &primary_address().await,
        900,
        5_000,
        &[(700, 0, 60_000_000, PX_RAW)],
    );
    rpc.set_send_scripts(vec![cancel_script()]);
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    prepare(&cache);
    client.connect().await.expect("connect");
    drain(&mut rx);
    (client, rx, cache)
}

/// Spec §1.9 Table: a line that names an entry with no order moves the
/// table like any other, and the entry's `OrderStatusReport` is sent in
/// place of its event. Here the entry came from the read at `connect`, the
/// cache holds no order under its venue order id, and the line is its
/// cancel's: the report is `CANCELED`, under no client order id, and no
/// `OrderCanceled` is emitted.
#[tokio::test]
async fn a_line_of_an_entry_with_no_order_sends_the_entry_s_report_in_its_event_s_place() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_an_order_on_chain(&rpc, |_| {}).await;
    assert_eq!(
        client.table().entries[&(0, 700)],
        entry(0, PX_RAW, 60_000_000, 60_000_000)
    );
    client
        .cancel_order(cancel(spot, "O-CMD", vid(700)))
        .unwrap();
    eventually(|| client.task_count() == IDLE_TASKS).await;

    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-700".to_string(),
            None,
            OrderStatus::Canceled,
            "0.060000000".to_string(),
            "0.000000000".to_string()
        )
    );
    assert_eq!(
        (
            reports[0].instrument_id,
            reports[0].order_side,
            reports[0].price
        ),
        (spot, Some(OrderSide::Buy), Some(Price::from(PX)))
    );
    assert!(client.table().entries.is_empty(), "the table moved");
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Table, §2.4: `register_external_order` records the order the
/// node registered under an entry's venue order id, and the entry's events
/// name it from then on. It emits nothing.
#[tokio::test]
async fn an_entry_s_events_name_the_order_the_node_registered() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_an_order_on_chain(&rpc, |_| {}).await;
    let external = ClientOrderId::from("0-700");
    let calls = rpc.total_calls();
    client.register_external_order(
        external,
        vid(700).unwrap(),
        spot,
        StrategyId::from("EXTERNAL"),
        UnixNanos::default(),
    );
    // One that names no entry is not recorded.
    client.register_external_order(
        ClientOrderId::from("0-999"),
        vid(999).unwrap(),
        spot,
        StrategyId::from("EXTERNAL"),
        UnixNanos::default(),
    );
    assert!(drain(&mut rx).is_empty(), "no event");
    assert_eq!(rpc.total_calls(), calls, "no RPC");

    client
        .cancel_order(cancel(spot, "O-CMD", vid(700)))
        .unwrap();
    eventually(|| client.task_count() == IDLE_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(shape(&orders), [("Canceled", vid(700))]);
    assert_eq!(
        (orders[0].client_order_id(), orders[0].strategy_id()),
        (external, StrategyId::from("EXTERNAL"))
    );
}

/// Spec §1.9 Table: with no submit of this process and no registration, an
/// entry's order is the cache's under its venue order id at the last cache
/// read, here an order a persistent cache restored; and the node's
/// registration, when there is one, comes before it.
#[tokio::test]
async fn an_entry_s_events_name_the_cached_order_unless_the_node_registered_one() {
    let spot = spot_id().await;
    for registered in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, _cache) = with_an_order_on_chain(&rpc, |cache| {
            cache_open(cache, &gtc("O-RESTORED", spot, OrderSide::Buy), 700);
        })
        .await;
        // The cached order's quantity, 0.1, is the entry's.
        assert_eq!(
            client.table().entries[&(0, 700)],
            entry(0, PX_RAW, QTY_RAW, 60_000_000)
        );
        if registered {
            client.register_external_order(
                ClientOrderId::from("O-REGISTERED"),
                vid(700).unwrap(),
                spot,
                strategy_id(),
                UnixNanos::default(),
            );
        }
        client
            .cancel_order(cancel(spot, "O-CMD", vid(700)))
            .unwrap();
        eventually(|| client.task_count() == IDLE_TASKS).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(reports.is_empty(), "{reports:?}");
        assert_eq!(shape(&orders), [("Canceled", vid(700))]);
        let named = if registered {
            "O-REGISTERED"
        } else {
            "O-RESTORED"
        };
        assert_eq!(orders[0].client_order_id(), ClientOrderId::from(named));
    }
}

// ── Client: settle, scan, re-base (spec §1.9 Fill path) ──

/// The order-state interval of the default config, and a little more: what
/// a test waits for one pass of it to be over.
const PASS: Duration = Duration::from_millis(5_000);
const A_LITTLE: Duration = Duration::from_millis(100);

/// The logs of another party's swap on instrument 0 that fills our resting
/// order `order_id` (on `side`, at `PX`) for `qty`, paying it `rebates`: the
/// swap's head (`seq_no`), the fill (`seq_no + 1`), and with `revoked` the
/// program's revoke of what is left, which is nothing here (`seq_no + 2`);
/// then the taker's fees.
fn swap_logs(
    order_id: i64,
    side: u8,
    qty: i64,
    rebates: i64,
    seq_no: i64,
    revoked: bool,
) -> Vec<String> {
    swap_logs_leaving(order_id, side, qty, rebates, seq_no, revoked.then_some(0))
}

/// `swap_logs`, the program's revoke saying `left` was left of the order
/// when it gives one.
fn swap_logs_leaving(
    order_id: i64,
    side: u8,
    qty: i64,
    rebates: i64,
    seq_no: i64,
    left: Option<i64>,
) -> Vec<String> {
    let head = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        instr_id: InstrId(0),
        seq_no,
        ..Default::default()
    };
    let fill = SpotFillOrderReport {
        tag: log_type::SPOT_FILL_ORDER,
        side,
        client_id: ClientId(65),
        order_id,
        qty,
        price: PX_RAW,
        rebates,
        seq_no: seq_no + 1,
        ..Default::default()
    };
    let revoke = SpotOrderRevokeReport {
        tag: log_type::SPOT_ORDER_REVOKE,
        side,
        client_id: ClientId(65),
        order_id,
        qty: left.unwrap_or_default(),
        seq_no: seq_no + 2,
        ..Default::default()
    };
    let fees = SpotFeesReport {
        seq_no: seq_no + 3,
        ..fees_report(450)
    };
    let mut reports = vec![bytemuck::bytes_of(&head), bytemuck::bytes_of(&fill)];
    if left.is_some() {
        reports.push(bytemuck::bytes_of(&revoke));
    }
    reports.push(bytemuck::bytes_of(&fees));
    program_data_lines(&reports)
}

/// A transaction of the chain that the client did not send: `signature`
/// landed at `slot` with `logs`.
fn landed(rpc: &ScriptedRpc, signature: &str, slot: u64, logs: Vec<String>) {
    let count = venue_invocations(&logs);
    rpc.set_transaction(signature, Seq::of([Some((slot, None, logs, count))]));
}

/// Instrument 0's signature page, newest first: `(signature, slot)` each,
/// none failed.
fn page(rpc: &ScriptedRpc, entries: &[(&str, u64)]) {
    let entries = entries
        .iter()
        .map(|(signature, slot)| ((*signature).to_string(), *slot, None))
        .collect();
    rpc.set_signatures(&instr0_pubkey(), entries);
}

/// The error records this thread logged that hold `text`.
fn errors_holding(text: &str) -> Vec<String> {
    captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Error && msg.contains(text))
        .map(|(_, msg)| msg)
        .collect()
}

/// The warn records this thread logged of an order-state read dropped by
/// Settle that hold `text`.
fn drops_holding(text: &str) -> Vec<String> {
    captured_logs()
        .into_iter()
        .filter(|(level, msg)| {
            *level == log::Level::Warn && msg.contains("the read is dropped") && msg.contains(text)
        })
        .map(|(_, msg)| msg)
        .collect()
}

/// The info records this thread logged of a transaction the scan applied
/// that gave an event (spec §1.9 Scan).
fn scan_applies() -> Vec<String> {
    captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Info && msg.contains("[log:scan-apply]"))
        .map(|(_, msg)| msg)
        .collect()
}

/// A connected client whose table holds bid 700 of the cached order
/// `O-REST` (0.1 at `PX`, 0.06 remaining), with `base = (900, 5 000)`.
async fn with_a_cached_order_on_chain(
    rpc: &Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let spot = spot_id().await;
    let (client, rx, cache) = with_an_order_on_chain(rpc, |cache| {
        cache_open(cache, &gtc("O-REST", spot, OrderSide::Buy), 700);
    })
    .await;
    assert_eq!(client.table().base, BTreeMap::from([(0, (900, 5_000))]));
    (client, rx, cache)
}

fn maker_usdc(trade_id: &str, qty: &str, px: &str, commission: &str) -> FillShown {
    (
        trade_id.to_string(),
        qty.to_string(),
        px.to_string(),
        commission.to_string(),
        LiquiditySide::Maker,
        "USDC".to_string(),
    )
}

/// Spec §1.9 Settle and Scan, with no hint: another party's swap fills part
/// of our resting order. The next read differs from the table; it is
/// settled one interval after it was taken, the scan of `(base.slot, s]`
/// applies the swap, and its line is the order's one maker `OrderFilled`:
/// trade id `{instr}-{seq_no}-M`, the rebate as a negative commission, and
/// one `info` line names the swap and its slot. Another trader's swap in the
/// window, with no line of ours, is read and gives nothing, and no line. The
/// comparison then agrees and `base` is the read.
#[tokio::test(start_paused = true)]
async fn a_fill_that_no_hint_named_is_found_by_the_scan_one_interval_later() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    capture_logs();
    landed(
        &rpc,
        "SWAP",
        905,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    let theirs = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        instr_id: InstrId(0),
        seq_no: 5_004,
        ..Default::default()
    };
    let fees = SpotFeesReport {
        seq_no: 5_006,
        ..fees_report(450)
    };
    let other = program_data_lines(&[
        bytemuck::bytes_of(&theirs),
        bytemuck::bytes_of(&fill_report(30_000_000, 5_005)),
        bytemuck::bytes_of(&fees),
    ]);
    landed(&rpc, "OTHER", 907, other);
    page(&rpc, &[("OTHER", 907), ("SWAP", 905)]);
    script_order_state(&rpc, &primary, 910, 5_007, &[(700, 0, 50_000_000, PX_RAW)]);

    // The first interval takes the read. It is not settled yet.
    tokio::time::sleep(PASS + A_LITTLE).await;
    assert!(drained_orders(&mut rx).is_empty());
    assert_eq!(client.table().base[&0], (900, 5_000));
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0);

    tokio::time::sleep(PASS).await;
    let events = drained_orders(&mut rx);
    assert_eq!(shape(&events), [("Filled", vid(700))]);
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    let OrderEventAny::Filled(f) = &events[0] else {
        unreachable!()
    };
    assert_eq!(
        (f.client_order_id, f.order_side),
        (ClientOrderId::from("O-REST"), OrderSide::Buy)
    );
    let table = client.table();
    assert_eq!(
        table.entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 50_000_000)
    );
    assert_eq!(table.base[&0], (910, 5_007));
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    assert_eq!(rpc.transaction_calls(), ["SWAP", "OTHER"]);
    let applied =
        ["deriverse: scan applied tx SWAP at slot 905 to orders of ours: 1 effect(s) [log:scan-apply]"];
    assert_eq!(scan_applies(), applied);

    // Settled: later passes read, agree, and scan nothing.
    tokio::time::sleep(3 * PASS).await;
    assert!(drain(&mut rx)
        .iter()
        .all(|e| matches!(e, ExecutionEvent::Account(_))));
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    assert_eq!(rpc.transaction_calls(), ["SWAP", "OTHER"]);
    assert_eq!(scan_applies(), applied);
}

/// Spec §1.9 Apply and Scan: a transaction is applied only with `err =
/// null`. A page entry that carries an error is not read, and a reply that
/// carries one is not applied; neither's lines are read. The settling ends
/// in the re-base: no `OrderFilled`, one `OrderStatusReport` of the entry.
#[tokio::test(start_paused = true)]
async fn a_failed_transaction_s_lines_are_not_read() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let lines = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    let err = instruction_error(2, 131);
    rpc.set_transaction(
        "FAILED",
        Seq::of([Some((
            905,
            Some(err.clone()),
            lines.clone(),
            venue_invocations(&lines),
        ))]),
    );
    let count = venue_invocations(&lines);
    rpc.set_transaction(
        "LATE-ERR",
        Seq::of([Some((906, Some(err.clone()), lines, count))]),
    );
    rpc.set_signatures(
        &instr0_pubkey(),
        vec![
            ("LATE-ERR".to_string(), 906, None),
            ("FAILED".to_string(), 905, Some(err)),
        ],
    );
    script_order_state(&rpc, &primary, 910, 5_003, &[(700, 0, 50_000_000, PX_RAW)]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;

    assert_eq!(rpc.transaction_calls(), ["LATE-ERR"]);
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-700".to_string(),
            Some("O-REST".to_string()),
            OrderStatus::PartiallyFilled,
            "0.100000000".to_string(),
            "0.050000000".to_string()
        )
    );
    assert_eq!(client.table().entries[&(0, 700)].remaining, 50_000_000);
}

/// Spec §1.9 Scan and Re-base: a page of `HISTORY_SCAN_MAX` entries whose
/// oldest is past `base.slot` does not reach back to the settled read:
/// nothing of it is read or applied, and the read is re-based on. The
/// entry's `remaining` moves by the difference, one `OrderStatusReport`
/// states it, and no `OrderFilled` is emitted. A page of as many entries
/// whose oldest is at `base.slot` is scanned.
#[tokio::test(start_paused = true)]
async fn a_window_the_page_does_not_cover_is_re_based_not_scanned() {
    let primary = primary_address().await;
    for (oldest, scanned) in [(901, false), (900, true)] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
        landed(
            &rpc,
            "SWAP",
            905,
            swap_logs(700, 0, 10_000_000, 56, 5_000, false),
        );
        // Newest first: the swap, then others' transactions back to `oldest`.
        let mut entries = vec![("SWAP".to_string(), 905, None)];
        entries.extend((1..HISTORY_SCAN_MAX).map(|i| (format!("OTHER{i}"), oldest, None)));
        assert_eq!(entries.len(), HISTORY_SCAN_MAX);
        rpc.set_signatures(&instr0_pubkey(), entries);
        script_order_state(&rpc, &primary, 910, 5_003, &[(700, 0, 50_000_000, PX_RAW)]);
        tokio::time::sleep(2 * PASS + A_LITTLE).await;

        let (reports, orders) = drained_reports(&mut rx);
        let table = client.table();
        assert_eq!(
            table.entries[&(0, 700)],
            entry(0, PX_RAW, QTY_RAW, 50_000_000)
        );
        assert_eq!(table.base[&0], (910, 5_003));
        assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
        if scanned {
            assert_eq!(shape(&orders), [("Filled", vid(700))], "oldest at {oldest}");
            assert!(reports.is_empty(), "{reports:?}");
            assert_eq!(rpc.transaction_calls(), ["SWAP"]);
        } else {
            assert!(orders.is_empty(), "oldest at {oldest}: {orders:?}");
            assert_eq!(rpc.transaction_calls(), Vec::<String>::new());
            assert_eq!(reports.len(), 1);
            assert_eq!(
                report_shown(&reports[0]),
                (
                    "0-700".to_string(),
                    Some("O-REST".to_string()),
                    OrderStatus::PartiallyFilled,
                    "0.100000000".to_string(),
                    "0.050000000".to_string()
                )
            );
        }
    }
}

/// Spec §1.9 Settle and Re-base: an entry two consecutive reads do not
/// hold, with no report of its leaving found by either read's scan. The
/// first read is dropped, one `warn` naming the entry, and the instrument
/// is marked; at the second the entry goes with no event and one `error`
/// that names it.
#[tokio::test(start_paused = true)]
async fn an_entry_gone_with_no_report_gives_no_event_and_one_error() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    script_order_state(&rpc, &primary, 910, 5_003, &[]);
    capture_logs();
    tokio::time::sleep(2 * PASS + A_LITTLE).await;

    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    let table = client.table();
    assert!(
        table.entries.contains_key(&(0, 700)),
        "the first read is dropped"
    );
    assert_eq!(table.base[&0], (900, 5_000));
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());

    tokio::time::sleep(PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    let table = client.table();
    assert!(table.entries.is_empty());
    assert_eq!(table.base[&0], (911, 5_003));
    assert_eq!(
        rpc.calls(Method::GetSignaturesForAddress),
        2,
        "scanned first, at each read"
    );
    let errors = errors_holding("0-700");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert_eq!(drops_holding("0-700").len(), 1);
}

/// Spec §1.9 Settle: one reply that is not of one moment. The order rests,
/// its submit's `N` at 5 001; the next reply's instrument header is past
/// that `N` (head 5 002) and its order accounts do not hold the order. After
/// the scan the read still lacks the entry, and the instrument is not
/// marked: the read is dropped, one `warn` naming the entry, no `error`, no
/// event, and `base` stays. Between that read and the next, a cancel of the
/// order is sent to the venue, not denied, and another party's fill of it,
/// hinted, is its maker `OrderFilled`. The next read holds the order: it
/// agrees, and `base` is that read.
#[tokio::test(start_paused = true)]
async fn a_read_whose_header_is_past_an_order_its_order_accounts_lack_is_dropped_once() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state_row_kept(&rpc, &primary, 900, 5_000, &[]);
    rpc.set_send_scripts(vec![
        SendScript::confirmed(905, resting_at(700, QTY_RAW, 5_000)),
        pending_script(),
    ]);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit(&client, &cache, &gtc("O-A", spot, OrderSide::Buy));
    eventually(|| client.table().entries.contains_key(&(0, 700))).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(700))]
    );
    capture_logs();
    // The torn reply: the header past the order's `N`, the order accounts
    // without the order.
    script_order_state_row_kept(&rpc, &primary, 906, 5_002, &[]);
    tokio::time::sleep(PASS + A_LITTLE).await;
    // The next reply holds the order, with what the fill below left.
    script_order_state(&rpc, &primary, 908, 5_006, &[(700, 0, 60_000_000, PX_RAW)]);
    tokio::time::sleep(PASS).await;

    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert_eq!(table.entries[&(0, 700)], entry(0, PX_RAW, QTY_RAW, QTY_RAW));
    assert_eq!(table.base[&0], (900, 5_000), "base stays");
    let dropped = drops_holding("0-700");
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    assert!(
        dropped[0].contains("slot 906 (sequence head 5002)"),
        "{dropped:?}"
    );
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());

    // Between the two reads: the cancel is sent, the fill applied.
    client.cancel_order(cancel(spot, "O-A", vid(700))).unwrap();
    eventually(|| rpc.sent().len() == 2).await;
    let swap = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
    landed(&rpc, "SWAP", 907, swap.clone());
    assert!(feed.notify("SWAP", 907, swap));
    tokio::time::sleep(A_LITTLE).await;
    let events = drained_orders(&mut rx);
    assert_eq!(shape(&events), [("Filled", vid(700))], "no cancel denied");
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5003-M",
            "0.040000000",
            PX,
            "-0.00005600 USDC"
        )]
    );

    // The next read agrees.
    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert_eq!(table.entries[&(0, 700)].remaining, 60_000_000);
    assert_eq!(table.base[&0], (908, 5_006));
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());
}

/// A connected client with the hint and `base = (900, 5 000)`, whose bid
/// `O-A` (venue order 700, 0.1 at `PX`) rests whole, its `N` at 5 001.
/// `then`: the confirm scripts of the sends after its submit.
async fn with_a_bid_resting(
    rpc: &Arc<ScriptedRpc>,
    then: Vec<SendScript>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    HintFeed,
) {
    let spot = spot_id().await;
    script_order_state_row_kept(rpc, &primary_address().await, 900, 5_000, &[]);
    let mut sends = vec![SendScript::confirmed(905, resting_at(700, QTY_RAW, 5_000))];
    sends.extend(then);
    rpc.set_send_scripts(sends);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit(&client, &cache, &gtc("O-A", spot, OrderSide::Buy));
    eventually(|| client.table().entries.contains_key(&(0, 700))).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(700))]
    );
    assert_eq!(client.table().base[&0], (900, 5_000));
    (client, rx, feed)
}

/// Another party's swap of `signature`, landed at `slot`, fills `qty` of
/// bid 700 (its line at `seq_no + 1`); its notification is read and the
/// swap applied.
async fn hinted_fill(rpc: &ScriptedRpc, feed: &HintFeed, swap: (&str, u64, i64, i64)) {
    let (signature, slot, qty, seq_no) = swap;
    let logs = swap_logs(700, 0, qty, 56, seq_no, false);
    landed(rpc, signature, slot, logs.clone());
    assert!(feed.notify(signature, slot, logs));
    tokio::time::sleep(A_LITTLE).await;
}

/// Spec §1.9 Re-base, the first bullet: one reply that is not of one
/// moment, its order accounts newer than its instrument header. Bid 700
/// rests whole; another party's fill of 0.04 of it, hinted, is its maker
/// `OrderFilled` (line 5 003). The next replies' header is not past that
/// line (head 5 003) and their order accounts hold what the fill left. The
/// table as of that head holds 0.1 and the read 0.06, the entry as the fill
/// past the head left it: the re-base moves nothing and sends no report, and
/// `base` is the read. A reply of one moment past the line agrees.
#[tokio::test(start_paused = true)]
async fn a_read_whose_order_accounts_hold_a_fill_past_its_head_moves_no_entry() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, feed) = with_a_bid_resting(&rpc, Vec::new()).await;
    hinted_fill(&rpc, &feed, ("SWAP", 907, 40_000_000, 5_002)).await;
    assert_eq!(
        fills_shown(&drained_orders(&mut rx)),
        [maker_usdc(
            "0-5003-M",
            "0.040000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    script_order_state(&rpc, &primary, 908, 5_003, &[(700, 0, 60_000_000, PX_RAW)]);
    // 5 s: the read. 10 s: it is settled, and the next one taken alike.
    tokio::time::sleep(2 * PASS).await;

    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert_eq!(
        table.entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 60_000_000)
    );
    assert_eq!(table.base[&0], (908, 5_003));

    script_order_state(&rpc, &primary, 912, 5_005, &[(700, 0, 60_000_000, PX_RAW)]);
    tokio::time::sleep(2 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert_eq!(table.entries[&(0, 700)].remaining, 60_000_000);
    assert_eq!(table.base[&0], (912, 5_005));
}

/// Spec §1.9 Re-base, the first bullet: two fills of bid 700 past the
/// head, 0.03 (line 5 003) and 0.02 (line 5 006), each hinted and applied,
/// in `seq_no` order and the later first. The reply's header is not past
/// the first line (head 5 003) and its order accounts hold 0.07, what the
/// first left: the moment between the two. The entry is as the first fill
/// past the head left it, in `seq_no` order: nothing moves and no report
/// is sent, whichever fill was applied first.
#[tokio::test(start_paused = true)]
async fn a_read_whose_order_accounts_hold_the_first_of_two_fills_past_its_head_moves_no_entry() {
    let primary = primary_address().await;
    for later_first in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, feed) = with_a_bid_resting(&rpc, Vec::new()).await;
        let mut swaps = [
            ("SWAP-1", 907, 30_000_000, 5_002),
            ("SWAP-2", 908, 20_000_000, 5_005),
        ];
        if later_first {
            swaps.reverse();
        }
        for swap in swaps {
            hinted_fill(&rpc, &feed, swap).await;
        }
        assert_eq!(drained_orders(&mut rx).len(), 2, "two maker fills");
        assert_eq!(client.table().entries[&(0, 700)].remaining, 50_000_000);
        script_order_state(&rpc, &primary, 910, 5_003, &[(700, 0, 70_000_000, PX_RAW)]);
        tokio::time::sleep(2 * PASS).await;

        let (reports, events) = drained_reports(&mut rx);
        assert!(
            reports.is_empty() && events.is_empty(),
            "later first {later_first}: {reports:?} {events:?}"
        );
        let table = client.table();
        assert_eq!(
            table.entries[&(0, 700)].remaining,
            50_000_000,
            "later first {later_first}"
        );
        assert_eq!(table.base[&0], (910, 5_003));
    }
}

/// Spec §1.9 Re-base, the first bullet, and Bound: what that bullet's
/// condition costs. Another party's fill of 0.04 of bid 700 (line 5 003)
/// that no feeder reads (no notification; the signature page does not list
/// it), then another of 0.04 (line 5 006), hinted and applied. The reads of
/// one moment between the two (head 5 005, 0.06) hold the entry as the fill
/// past their head left it: the re-base moves nothing. The read past both
/// lines (head 5 008, 0.02) moves `remaining` by the unread fill, and one
/// report states it: filled 0.08. When a third fill (0.02, line 5 009),
/// hinted, empties the order first, the reads after it hold no order: the
/// first is dropped, the second's re-base takes the entry off with one
/// error and no event, and the unread fill reaches the node in no event.
#[tokio::test(start_paused = true)]
async fn an_unread_fill_below_the_head_equal_to_a_fill_past_it_moves_its_entry_a_read_later() {
    let primary = primary_address().await;
    for emptied in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, feed) = with_a_bid_resting(&rpc, Vec::new()).await;
        capture_logs();
        hinted_fill(&rpc, &feed, ("SWAP-2", 909, 40_000_000, 5_005)).await;
        assert_eq!(shape(&drained_orders(&mut rx)), [("Filled", vid(700))]);
        script_order_state(&rpc, &primary, 908, 5_005, &[(700, 0, 60_000_000, PX_RAW)]);
        tokio::time::sleep(2 * PASS).await;

        let (reports, events) = drained_reports(&mut rx);
        assert!(
            reports.is_empty() && events.is_empty(),
            "emptied {emptied}: {reports:?} {events:?}"
        );
        assert_eq!(client.table().entries[&(0, 700)].remaining, 60_000_000);

        if !emptied {
            script_order_state(&rpc, &primary, 912, 5_008, &[(700, 0, 20_000_000, PX_RAW)]);
            tokio::time::sleep(2 * PASS).await;
            let (reports, events) = drained_reports(&mut rx);
            assert!(events.is_empty(), "{events:?}");
            let shown: Vec<_> = reports.iter().map(report_shown).collect();
            assert_eq!(
                shown,
                [(
                    "0-700".to_string(),
                    Some("O-A".to_string()),
                    OrderStatus::PartiallyFilled,
                    "0.100000000".to_string(),
                    "0.080000000".to_string()
                )]
            );
            let table = client.table();
            assert_eq!(table.entries[&(0, 700)].remaining, 20_000_000);
            assert_eq!(table.base[&0], (912, 5_008));
            continue;
        }
        hinted_fill(&rpc, &feed, ("SWAP-3", 911, 20_000_000, 5_008)).await;
        script_order_state_row_kept(&rpc, &primary, 912, 5_010, &[]);
        tokio::time::sleep(3 * PASS).await;
        let (reports, events) = drained_reports(&mut rx);
        assert!(reports.is_empty(), "{reports:?}");
        assert_eq!(
            fills_shown(&events),
            [maker_usdc(
                "0-5009-M",
                "0.020000000",
                PX,
                "-0.00005600 USDC"
            )]
        );
        assert!(client.table().entries.is_empty());
        assert_eq!(drops_holding("0-700").len(), 1);
        assert_eq!(errors_holding("rests no more").len(), 1);
    }
}

/// Spec §1.9 Re-base, the third bullet: one reply that is not of one
/// moment, its instrument header newer than its order accounts. Bid 700
/// rests whole, and its cancel takes it off (line 5 002): `OrderCanceled`.
/// The next reply's header is past that line (head 5 004) and its order
/// accounts still hold the order whole. The table as of that head holds no
/// entry, and a movement of the journal names the order: the re-base makes
/// no entry of it and sends no report. The read after it, which does not
/// hold the order, agrees: no read is dropped and no error is logged.
#[tokio::test(start_paused = true)]
async fn an_order_canceled_below_the_head_is_not_adopted_by_a_read_still_holding_it() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let line = SpotOrderCancelReport {
        seq_no: 5_002,
        ..cancel_report(700, QTY_RAW)
    };
    let cancel_tx = SendScript::confirmed(906, program_data_lines(&[bytemuck::bytes_of(&line)]));
    let (client, mut rx, _feed) = with_a_bid_resting(&rpc, vec![cancel_tx]).await;
    capture_logs();
    script_order_state(&rpc, &primary, 910, 5_004, &[(700, 0, QTY_RAW, PX_RAW)]);
    client.cancel_order(cancel(spot, "O-A", vid(700))).unwrap();
    eventually(|| client.table().entries.is_empty()).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Canceled", vid(700))]);
    // 5 s: the read. 10 s: it is settled, and a read without the order taken.
    tokio::time::sleep(PASS + A_LITTLE).await;
    script_order_state_row_kept(&rpc, &primary, 914, 5_004, &[]);
    tokio::time::sleep(PASS).await;

    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert!(table.entries.is_empty(), "{:?}", table.entries);
    assert_eq!(table.base[&0], (910, 5_004));

    // 15 s: the read without the order agrees.
    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert!(table.entries.is_empty());
    assert_eq!(table.base[&0], (914, 5_004));
    assert_eq!(drops_holding("0-700"), Vec::<String>::new());
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());
}

/// Spec §1.9 Settle, Scan, Apply: a reply one slot ahead of its
/// `context.slot`. Another party's swap fills all of our resting bid at
/// slot 906, and no hint is applied. The read answered at `context.slot`
/// 905 holds the instrument as of 906: its head past the swap, no order.
/// Its scan of `(900, 905]` does not reach the swap, and the read is
/// dropped: `base` stays at head 5 000, below the fill's line. The next
/// read's scan of `(900, 907]` applies the swap: the order's one maker
/// `OrderFilled`, and the entry goes.
#[tokio::test(start_paused = true)]
async fn a_whole_fill_one_slot_past_a_read_ahead_of_its_slot_is_one_order_filled() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    capture_logs();
    landed(
        &rpc,
        "SWAP",
        906,
        swap_logs(700, 0, 60_000_000, 56, 5_000, false),
    );
    page(&rpc, &[("SWAP", 906)]);
    script_order_state_row_kept(&rpc, &primary, 905, 5_004, &[]);
    tokio::time::sleep(PASS + A_LITTLE).await;
    script_order_state_row_kept(&rpc, &primary, 907, 5_004, &[]);
    tokio::time::sleep(PASS).await;

    assert!(drained_orders(&mut rx).is_empty());
    let table = client.table();
    assert!(table.entries.contains_key(&(0, 700)));
    assert_eq!(
        table.base[&0],
        (900, 5_000),
        "the head stays below the fill's line, 5 001"
    );
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(
        rpc.transaction_calls(),
        Vec::<String>::new(),
        "not in the window"
    );

    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(shape(&events), [("Filled", vid(700))]);
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5001-M",
            "0.060000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    let table = client.table();
    assert!(table.entries.is_empty());
    assert_eq!(table.base[&0], (907, 5_004));
    assert_eq!(rpc.transaction_calls(), ["SWAP"]);
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());
}

/// Spec §1.9 Settle, Scan: the fill's transaction is not on the
/// instrument's signature page yet at the first scan. Another party's swap
/// fills all of our resting bid; the read after it holds no order, and its
/// scan finds nothing to apply: the read is dropped. The page lists the swap
/// by the next read's scan, which applies it: the order's one maker
/// `OrderFilled`, and no entry is dropped with no event. That read agrees
/// after its scan, which unmarks the instrument: the read after it, which
/// lacks a new entry, is dropped in turn, not acted on.
#[tokio::test(start_paused = true)]
async fn a_fill_the_page_lists_only_at_the_next_scan_is_one_order_filled() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    capture_logs();
    landed(
        &rpc,
        "SWAP",
        905,
        swap_logs(700, 0, 60_000_000, 56, 5_000, false),
    );
    script_order_state_row_kept(&rpc, &primary, 910, 5_004, &[]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    assert!(drained_orders(&mut rx).is_empty());
    assert!(client.table().entries.contains_key(&(0, 700)));
    assert_eq!(drops_holding("0-700").len(), 1);

    page(&rpc, &[("SWAP", 905)]);
    // A new order rests, its `N` at 5 011; the read after the next lacks it.
    rpc.set_send_scripts(vec![SendScript::confirmed(
        912,
        resting_at(701, QTY_RAW, 5_010),
    )]);
    submit(&client, &cache, &gtc("O-NEXT", spot, OrderSide::Buy));
    eventually(|| client.table().entries.contains_key(&(0, 701))).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(701))]
    );
    script_order_state_row_kept(&rpc, &primary, 912, 5_012, &[]);
    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(shape(&events), [("Filled", vid(700))]);
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5001-M",
            "0.060000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    let table = client.table();
    assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&(0, 701)]);
    assert_eq!(table.base[&0], (911, 5_004));
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());

    // The read that lacks the new entry is dropped, not acted on.
    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let table = client.table();
    assert!(table.entries.contains_key(&(0, 701)));
    assert_eq!(table.base[&0], (911, 5_004));
    assert_eq!(drops_holding("0-701").len(), 1);
    assert_eq!(errors_holding("0-701"), Vec::<String>::new());
}

/// Spec §1.9 Settle: the mark lasts until a read settles. A read without
/// the entry is dropped and marks the instrument; the next read holds the
/// entry and agrees, which unmarks it; a later read without the entry is
/// dropped again, not acted on, and the entry stays; the read after it
/// holds the entry again and agrees.
#[tokio::test(start_paused = true)]
async fn a_read_that_agrees_unmarks_its_instrument() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    capture_logs();
    let resting = [(700, 0, 60_000_000, PX_RAW)];
    // The reads at 5, 10, 15 and 20 s: without, with, without, with.
    script_order_state_row_kept(&rpc, &primary, 905, 5_000, &[]);
    tokio::time::sleep(PASS + A_LITTLE).await;
    script_order_state(&rpc, &primary, 906, 5_000, &resting);
    tokio::time::sleep(PASS).await;
    script_order_state_row_kept(&rpc, &primary, 907, 5_000, &[]);
    tokio::time::sleep(PASS).await;
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(
        client.table().base[&0],
        (906, 5_000),
        "the second read agreed"
    );
    script_order_state(&rpc, &primary, 908, 5_000, &resting);
    tokio::time::sleep(PASS).await;
    assert_eq!(drops_holding("0-700").len(), 2, "dropped again");
    assert_eq!(
        client.table().entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 60_000_000)
    );
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());

    tokio::time::sleep(PASS).await;
    assert_eq!(
        client.table().base[&0],
        (908, 5_000),
        "the fourth read agreed"
    );
    assert!(drain(&mut rx)
        .iter()
        .all(|e| matches!(e, ExecutionEvent::Account(_))));
}

/// Spec §1.9 Settle, Re-base, Hint: a read that holds an order the table
/// does not, and lacks no entry, is re-based on at once. An order of
/// another origin rests at one read and is filled before the next: the
/// re-base on the first makes it an entry and reports it, `ACCEPTED`; at the
/// settle of the next, which no longer holds it, the scan applies the
/// hinted fill, left to it, and the entry's report, `FILLED`, takes its
/// event's place.
#[tokio::test(start_paused = true)]
async fn an_order_a_re_base_adopts_and_that_is_filled_before_the_next_read_is_reported_filled() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state_row_kept(&rpc, &primary, 900, 5_000, &[]);
    let (mut client, mut rx, _cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    let other = (705, 1, 40_000_000, 77_000_000_000);
    script_order_state(&rpc, &primary, 905, 5_003, &[other]);
    tokio::time::sleep(PASS + A_LITTLE).await;
    let swap = swap_logs(705, 1, 40_000_000, 56, 5_004, false);
    landed(&rpc, "SWAP", 907, swap.clone());
    page(&rpc, &[("SWAP", 907)]);
    script_order_state_row_kept(&rpc, &primary, 908, 5_008, &[]);
    assert!(feed.notify("SWAP", 907, swap));
    tokio::time::sleep(2 * PASS).await;

    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [
            (
                "0-705".to_string(),
                None,
                OrderStatus::Accepted,
                "0.040000000".to_string(),
                "0.000000000".to_string()
            ),
            (
                "0-705".to_string(),
                None,
                OrderStatus::Filled,
                "0.040000000".to_string(),
                "0.040000000".to_string()
            ),
        ]
    );
    assert!(client.table().entries.is_empty());
}

/// Spec §1.9 Re-base: an order of the read that the table does not hold
/// becomes an entry, `quantity = remaining`, and its `OrderStatusReport` is
/// sent, once its instrument has no open submit. While a submit on the
/// instrument can still be resolved by its poll, the order is left to it.
#[tokio::test(start_paused = true)]
async fn an_order_the_table_does_not_hold_becomes_an_entry_once_no_submit_is_open() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for open_submit in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
        if open_submit {
            // Sent, never confirmed, never provably expired.
            rpc.set_send_scripts(vec![pending_script()]);
            submit(
                &client,
                &cache,
                &ioc_buy("O-PEND", spot, Quantity::from("0.200000000")),
            );
            eventually(|| rpc.sent().len() == 1).await;
            drain(&mut rx);
        }
        script_order_state(
            &rpc,
            &primary,
            910,
            5_003,
            &[
                (700, 0, 60_000_000, PX_RAW),
                (705, 1, 40_000_000, 77_000_000_000),
            ],
        );
        tokio::time::sleep(3 * PASS + A_LITTLE).await;

        let (reports, orders) = drained_reports(&mut rx);
        assert!(orders.is_empty(), "{orders:?}");
        let table = client.table();
        // Two reads are settled by now: the one at slot 910 and the next.
        assert_eq!(table.base[&0], (911, 5_003), "settled either way");
        if open_submit {
            assert!(reports.is_empty(), "{reports:?}");
            assert_eq!(table.entries.len(), 1, "705 is left to the open submit");
        } else {
            assert_eq!(
                table.entries[&(0, 705)],
                entry(1, 77_000_000_000, 40_000_000, 40_000_000)
            );
            assert_eq!(reports.len(), 1, "once, not at each pass");
            assert_eq!(
                report_shown(&reports[0]),
                (
                    "0-705".to_string(),
                    None,
                    OrderStatus::Accepted,
                    "0.040000000".to_string(),
                    "0.000000000".to_string()
                )
            );
            assert_eq!(reports[0].order_side, Some(OrderSide::Sell));
        }
    }
}

/// A connected client with `base = (900, 5 000)` and an empty table, whose
/// resting BUY `O-LATE` (venue order 700, 0.1 at `PX`, send 0) landed at
/// slot 905 and is not applied: its status is confirmed and its transaction
/// is readable only at the `reads`-th read of it. The submit is sent.
async fn with_a_submit_applied_late(
    rpc: &Arc<ScriptedRpc>,
    reads: usize,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let spot = spot_id().await;
    script_order_state_row_kept(rpc, &primary_address().await, 900, 5_000, &[]);
    let mut late = SendScript::confirmed(905, Vec::new());
    let mut answers = vec![None; reads - 1];
    let logs = resting_logs(700, 0, PX_RAW);
    let count = venue_invocations(&logs);
    answers.push(Some((905, None, logs, count)));
    late.transaction = Seq::of(answers);
    rpc.set_send_scripts(vec![late]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    assert_eq!(client.table().base, BTreeMap::from([(0, (900, 5_000))]));
    submit(&client, &cache, &gtc("O-LATE", spot, OrderSide::Buy));
    eventually(|| rpc.sent().len() == 1).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);
    (client, rx, cache)
}

/// A maker fill read before the resting order's own submit is applied (spec
/// §1.9 Apply, fourth row: a line that names no entry yields nothing). The
/// scan reads another party's swap while the order's submit is still
/// unapplied; the swap's line names no entry and gives no event. The submit,
/// applied after it, makes the entry for what its own logs left. The next
/// settle finds it differing from the read, the scan has nothing more to
/// apply, and the re-base moves `remaining` and reports the entry: the node
/// books the fill from that report, once, and no `OrderFilled` is emitted.
#[tokio::test(start_paused = true)]
async fn a_maker_fill_read_before_its_order_s_submit_is_applied_reaches_the_node_by_the_re_base() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The submit's transaction is readable 12 s in: after the pass at 10 s.
    let (client, mut rx, _cache) = with_a_submit_applied_late(&rpc, 25).await;
    let submit_signature = tx_signature(&rpc.sent()[0]);
    landed(
        &rpc,
        "SWAP",
        906,
        swap_logs(700, 0, 40_000_000, 56, 5_002, false),
    );
    page(&rpc, &[("SWAP", 906), (&submit_signature, 905)]);
    script_order_state(&rpc, &primary, 910, 5_006, &[(700, 0, 60_000_000, PX_RAW)]);

    // 5 s: the read. 10 s: it differs (the table holds nothing), the scan
    // reads the swap, and the order is left to its open submit.
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert!(rpc.transaction_calls().contains(&"SWAP".to_string()));
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    assert_eq!(client.table().entries, BTreeMap::new());
    assert_eq!(client.table().base[&0], (910, 5_006));

    // 12 s: the submit is applied. 15 s: the settle re-bases on the read.
    tokio::time::sleep(PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert_eq!(shape(&orders), [("Accepted", vid(700))]);
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-700".to_string(),
            Some("O-LATE".to_string()),
            OrderStatus::PartiallyFilled,
            "0.100000000".to_string(),
            "0.040000000".to_string()
        )
    );
    assert_eq!(
        client.table().entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 60_000_000)
    );
    // The swap is applied once: no later pass reads or reports it again.
    tokio::time::sleep(3 * PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    let swaps = rpc
        .transaction_calls()
        .iter()
        .filter(|s| *s == "SWAP")
        .count();
    assert_eq!(swaps, 1);
}

/// A revoke read before the resting order's own submit is applied: the
/// swap that filled the order and took the rest off is read by the scan
/// while the submit is unapplied, and its lines name no entry. (The scan
/// runs because the read holds an order of another origin, 705, which is
/// left to the open submit.) The submit, applied after it, makes an entry
/// of an order that rests no more. The next settle finds the read without
/// it and drops that read, one `warn`; the settle after it finds the same:
/// the entry goes, with no event and one `error` (what closes the node's
/// order is open, spec §7), and the order of another origin is taken.
#[tokio::test(start_paused = true)]
async fn a_revoke_read_before_its_order_s_submit_is_applied_ends_in_the_entry_going() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_submit_applied_late(&rpc, 25).await;
    let submit_signature = tx_signature(&rpc.sent()[0]);
    landed(
        &rpc,
        "SWAP",
        906,
        swap_logs_leaving(700, 0, 99_999_990, 56, 5_002, Some(10)),
    );
    page(&rpc, &[("SWAP", 906), (&submit_signature, 905)]);
    let other = (705, 1, 40_000_000, 77_000_000_000);
    script_order_state(&rpc, &primary, 910, 5_006, &[other]);

    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert!(rpc.transaction_calls().contains(&"SWAP".to_string()));
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    assert_eq!(client.table().entries, BTreeMap::new());

    capture_logs();
    tokio::time::sleep(PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert_eq!(shape(&orders), [("Accepted", vid(700))]);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        client.table().entries.keys().collect::<Vec<_>>(),
        [&(0, 700)],
        "the read without it is dropped"
    );
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());

    tokio::time::sleep(PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    // The order of another origin is taken now that no submit is open.
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(reports[0].venue_order_id, vid(705).unwrap());
    assert_eq!(
        client.table().entries.keys().collect::<Vec<_>>(),
        [&(0, 705)],
        "the entry of the revoked order went"
    );
    let errors = errors_holding("0-700");
    assert_eq!(errors.len(), 1, "{errors:?}");
}

/// Spec §1.9 Apply: an open submit is one a poll can still resolve. A
/// submit `connect` leaves unpolled (spec Invariant 17: its order is no
/// more in the cache) is not one: an order of the read on its instrument
/// is not left to it.
#[tokio::test(start_paused = true)]
async fn a_submit_connect_leaves_unpolled_is_no_open_submit() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    rpc.set_send_scripts(vec![pending_script()]);
    submit(
        &client,
        &cache,
        &ioc_buy("O-PEND", spot, Quantity::from("0.200000000")),
    );
    eventually(|| rpc.sent().len() == 1).await;
    client.disconnect().await.unwrap();
    // The node's cache is gone: the pending submit's order with it.
    cache.borrow_mut().reset();
    capture_logs();
    client.connect().await.expect("reconnect");
    assert_eq!(client.in_flight(), 1, "retained, and not polled");
    assert_eq!(errors_holding("O-PEND").len(), 1);
    drain(&mut rx);

    script_order_state(
        &rpc,
        &primary,
        910,
        5_003,
        &[
            (700, 0, 60_000_000, PX_RAW),
            (705, 1, 40_000_000, 77_000_000_000),
        ],
    );
    tokio::time::sleep(3 * PASS + A_LITTLE).await;
    let (reports, _) = drained_reports(&mut rx);
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(reports[0].venue_order_id, vid(705).unwrap());
    assert!(client.table().entries.contains_key(&(0, 705)));
}

// ── Client: the hint (spec §1.9 Hint, Invariants 4, 17, 21) ──

/// The tasks of an idle client that takes hints: the two intervals and the
/// task that reads the notifications.
const HINTED_TASKS: usize = IDLE_TASKS + 1;

type Hinted = (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
    HintFeed,
);

/// `with_a_cached_order_on_chain`, taking hints: bid 700 of the cached
/// order `O-REST` (0.1 at `PX`, 0.06 remaining), `base = (900, 5 000)`.
async fn hinted_with_an_order_on_chain(rpc: &Arc<ScriptedRpc>) -> Hinted {
    let spot = spot_id().await;
    let resting = [(700, 0, 60_000_000, PX_RAW)];
    script_order_state(rpc, &primary_address().await, 900, 5_000, &resting);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    cache_open(&cache, &gtc("O-REST", spot, OrderSide::Buy), 700);
    client.connect().await.expect("connect");
    drain(&mut rx);
    assert_eq!(client.task_count(), HINTED_TASKS);
    (client, rx, cache, feed)
}

/// A hinted client with `base = (900, 5 000)` and `resting` as its table,
/// whose resting BUY `O-LATE` (venue order 700, 0.1 at `PX`, send 0) landed
/// at slot 905 and is sent but not applied: its status reads as unknown for
/// `polls` polls, half a second apart, and confirmed after; its transaction
/// is readable all along.
async fn hinted_with_a_submit_confirmed_late(
    rpc: &Arc<ScriptedRpc>,
    resting: &[common::Resting],
    polls: usize,
) -> Hinted {
    let spot = spot_id().await;
    script_order_state_row_kept(rpc, &primary_address().await, 900, 5_000, resting);
    let mut late = SendScript::confirmed(905, resting_logs(700, 0, PX_RAW));
    let mut status = vec![None; polls];
    status.push(Some(confirmed_status(905, None)));
    late.status = Seq::of(status);
    rpc.set_send_scripts(vec![late]);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    for (order_id, _, _, _) in resting {
        let id = format!("O-{order_id}");
        cache_open(&cache, &gtc(&id, spot, OrderSide::Buy), *order_id);
    }
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit(&client, &cache, &gtc("O-LATE", spot, OrderSide::Buy));
    eventually(|| rpc.sent().len() == 1).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);
    (client, rx, cache, feed)
}

/// Spec §1.9 Hint, Invariant 4: a full notification with `err = null` that
/// holds a tag-11 line of ours is handed over as it is, with no read: one
/// maker `OrderFilled`, trade id `{instr}-{seq_no}-M`, the rebate as a
/// negative commission. The same notification again applies nothing, and
/// nothing reads it.
#[tokio::test]
async fn a_maker_fill_is_one_order_filled_by_its_hint() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let hinted = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    assert!(feed.notify("SWAP", 905, hinted.clone()));

    let events = order_events(&mut rx, 1).await;
    assert_eq!(shape(&events), [("Filled", vid(700))]);
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-REST"));
    assert_eq!(client.table().entries[&(0, 700)].remaining, 50_000_000);
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new());
    let reports = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert_eq!(reports.len(), 1);
    assert_eq!(
        (
            reports[0].trade_id.to_string().as_str(),
            reports[0].liquidity_side
        ),
        ("0-5001-M", LiquiditySide::Maker)
    );

    assert!(feed.notify("SWAP", 905, hinted));
    tokio::time::sleep(Duration::from_millis(50)).await;
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert!(drained_orders(&mut rx).is_empty(), "applied once");
    assert_eq!(
        rpc.transaction_calls(),
        Vec::<String>::new(),
        "and never read"
    );
}

/// Spec §1.9 Hint, §2.1: a notification with no slot is not full. Hinted, it
/// gets a notified read, and the reply is handed over at the reply's slot:
/// the reply's lines are applied, and the spec §1.8 read after them, at a
/// slot below the reply's, is not emitted. At slot 0 it would be.
#[tokio::test(start_paused = true)]
async fn a_hinted_notification_without_a_slot_is_read_and_applied_at_the_reply_s_slot() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    landed(
        &rpc,
        "SWAP",
        906,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    let resting = [(700, 0, 50_000_000, PX_RAW)];
    script_order_state(&rpc, &primary_address().await, 905, 5_002, &resting);
    let reads = rpc.account_state_calls().len();
    assert!(feed.send(deriverse_nt::rpc::ws::LogsNotification {
        slot: None,
        signature: "SWAP".to_string(),
        err: None,
        logs: swap_logs(700, 0, 99, 1, 4_000, false),
    }));

    let events = order_events(&mut rx, 1).await;
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(rpc.transaction_calls(), ["SWAP"]);
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert!(
        rpc.account_state_calls().len() > reads,
        "a spec §1.8 read after the fill"
    );
    assert_eq!(
        client.last_read_slot(),
        900,
        "the slot-905 read is below the reply's slot 906: not emitted"
    );
}

/// Spec §1.9 Hint, Invariant 21: what names a signature to read is a tag-11
/// or tag-14 line of the venue program with `client_id = c`, in a
/// notification with `err = null`, whose signature is no ledger entry's. A
/// failed transaction, another client's fill, a cancel of ours, a line of
/// ours another program emitted and a ledger entry's own transaction are
/// not read by the hint; the last, its log cut, is read by its own poll,
/// which the notification goes to (spec §1.6 step 7). A revoke of ours is
/// handed over, full, with no read.
#[tokio::test]
async fn a_notification_names_a_signature_only_by_a_fill_or_a_revoke_of_ours() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let ours = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    let revoke = swap_logs_leaving(700, 0, 59_999_990, 56, 5_000, Some(10));
    for signature in ["FAILED", "THEIRS", "CANCEL", "FOREIGN", "REVOKE"] {
        landed(&rpc, signature, 905, revoke.clone());
    }

    // A transaction that failed.
    assert!(feed.send(deriverse_nt::rpc::ws::LogsNotification {
        slot: Some(905),
        signature: "FAILED".to_string(),
        err: Some(instruction_error(2, 131)),
        logs: ours.clone(),
    }));
    // A fill of client 13's order.
    let theirs = program_data_lines(&[bytemuck::bytes_of(&fill_report(10_000_000, 5_001))]);
    assert!(feed.notify("THEIRS", 905, theirs));
    // Our own cancel's line: neither a fill nor a revoke.
    let cancel_line = program_data_lines(&[bytemuck::bytes_of(&cancel_report(700, 60_000_000))]);
    assert!(feed.notify("CANCEL", 905, cancel_line));
    // Our fill line, emitted inside another program's invocation.
    let other = "Sett1erwx2eqT5A8uvu8GBxDFT2W5TNnhirL7hLmb8m";
    let mut foreign = ours.clone();
    foreign[0] = format!("Program {other} invoke [1]");
    *foreign.last_mut().unwrap() = format!("Program {other} success");
    assert!(feed.notify("FOREIGN", 905, foreign));
    // A ledger entry's own transaction: sent, and not confirmed.
    rpc.set_send_scripts(vec![pending_script()]);
    submit(
        &client,
        &cache,
        &ioc_buy("O-PEND", spot, Quantity::from("0.200000000")),
    );
    eventually(|| rpc.sent().len() == 1).await;
    let pending = tx_signature(&rpc.sent()[0]);
    assert!(feed.notify(&pending, 905, cut(ours)));
    // Its woken poll's notified read returns nothing: `1 + WAKE_REREADS`
    // reads, and the hint adds none of its own.
    let woken = 1 + deriverse_nt::tx::send::WAKE_REREADS as usize;
    eventually(|| reads_of(&rpc, &pending) >= woken).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let hint_reads = || -> Vec<String> {
        let calls = rpc.transaction_calls();
        calls.into_iter().filter(|s| *s != pending).collect()
    };
    assert_eq!(hint_reads(), Vec::<String>::new());
    assert_eq!(
        reads_of(&rpc, &pending),
        woken,
        "read by its woken poll alone"
    );
    assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);

    // The program's revoke of our order.
    assert!(feed.notify("REVOKE", 905, revoke));
    let events = order_events(&mut rx, 2).await;
    assert_eq!(
        shape(&events),
        [("Filled", vid(700)), ("Canceled", vid(700))]
    );
    assert_eq!(hint_reads(), Vec::<String>::new());
    assert!(client.table().entries.is_empty());
}

/// Spec §1.9 Hint: with `c` unknown (no account-state read has seen the
/// ClientPrimary account) no line is ours, and no notification is read.
#[tokio::test]
async fn no_notification_is_read_while_the_client_id_is_unknown() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    landed(
        &rpc,
        "SWAP",
        905,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    assert!(feed.notify("SWAP", 905, swap_logs(700, 0, 10_000_000, 56, 5_000, false)));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new());
    assert!(drain(&mut rx).is_empty());
}

/// Spec §1.9 Hint, §4: a hinted signature whose notification is not full,
/// its log cut, gets a notified read, one read at once and up to
/// `WAKE_REREADS` more `WAKE_REREAD_MS` apart, then up to `HINT_ATTEMPTS −
/// 1` reads `signature_poll_interval_ms` apart, while the read returns
/// nothing; the first reply that holds the transaction is handed over.
/// Readable at the last read it is applied, whole by its count; never
/// readable, it is read six times and left to the scan.
#[tokio::test(start_paused = true)]
async fn a_cut_hinted_signature_gets_a_notified_read_then_up_to_hint_attempts_less_one_reads() {
    assert_eq!((HINT_ATTEMPTS, WAKE_REREADS, WAKE_REREAD_MS), (3, 3, 20));
    let whole = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    let lines = cut(whole.clone());
    for readable in [true, false] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
        let last = readable.then(|| (905, None, lines.clone(), venue_invocations(&whole)));
        rpc.set_transaction("SWAP", Seq::of([None, None, None, None, None, last, None]));
        assert!(feed.notify("SWAP", 905, lines.clone()));
        let t0 = tokio::time::Instant::now();

        // The notified read: at once, then 20 ms after each empty reply.
        for (at_ms, reads) in [(5, 1), (25, 2), (45, 3), (65, 4)] {
            tokio::time::sleep_until(t0 + Duration::from_millis(at_ms)).await;
            assert_eq!(rpc.transaction_calls().len(), reads, "at {at_ms} ms");
        }
        assert_eq!(
            client.task_count(),
            HINTED_TASKS + 1,
            "the hint's read is a task"
        );
        // Then 500 ms apart, from the notified read's last reply at 60 ms.
        for (at_ms, reads) in [(555, 4), (565, 5), (1_055, 5), (1_065, 6)] {
            tokio::time::sleep_until(t0 + Duration::from_millis(at_ms)).await;
            assert_eq!(rpc.transaction_calls().len(), reads, "at {at_ms} ms");
        }
        tokio::time::sleep(Duration::from_millis(2_000)).await;
        assert_eq!(rpc.transaction_calls().len(), 6, "and no more");
        assert_eq!(client.task_count(), HINTED_TASKS);
        let fills = shape(&drained_orders(&mut rx));
        if readable {
            assert_eq!(fills, [("Filled", vid(700))]);
        } else {
            assert_eq!(fills, [], "left to the scan");
            assert_eq!(client.table().entries[&(0, 700)].remaining, 60_000_000);
        }
    }
}

/// Spec §1.9 Hint, Scan and Apply: a hinted fill of an order whose submit is
/// not applied yet names no entry, and the instrument has that open submit:
/// the transaction stays unapplied, kept. The submit's own poll is late. At
/// the settle the scan applies the submit's transaction, then the fill's,
/// oldest first: the order's `OrderAccepted`, then its one maker
/// `OrderFilled`. The submit's outcome then hands the kept transaction over
/// again, and it is applied already: nothing more, and no read of it.
#[tokio::test(start_paused = true)]
async fn a_hinted_fill_kept_for_a_submit_the_scan_applies_first_is_one_order_filled() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The submit's own poll sees it confirmed 15 s in.
    let (client, mut rx, _cache, feed) = hinted_with_a_submit_confirmed_late(&rpc, &[], 30).await;
    let submit_signature = tx_signature(&rpc.sent()[0]);
    let swap = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
    landed(&rpc, "SWAP", 906, swap.clone());
    assert!(feed.notify("SWAP", 906, swap));
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(
        rpc.transaction_calls(),
        Vec::<String>::new(),
        "taken from its notification"
    );
    assert!(drained_orders(&mut rx).is_empty(), "and not applied");
    assert_eq!(client.table().entries, BTreeMap::new());

    page(&rpc, &[("SWAP", 906), (&submit_signature, 905)]);
    script_order_state(&rpc, &primary, 910, 5_006, &[(700, 0, 60_000_000, PX_RAW)]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(
        shape(&events),
        [("Accepted", vid(700)), ("Filled", vid(700))]
    );
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5003-M",
            "0.040000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(events[1].client_order_id(), ClientOrderId::from("O-LATE"));
    assert!(reports.is_empty(), "{reports:?}");
    let table = client.table();
    assert_eq!(
        table.entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 60_000_000)
    );
    assert_eq!(table.base[&0], (910, 5_006));
    assert_eq!(
        client.in_flight(),
        0,
        "the scan applied the submit: terminal"
    );

    // 15 s: the submit's own poll confirms a transaction already applied.
    tokio::time::sleep(2 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
    assert_eq!(client.task_count(), HINTED_TASKS, "the poll ended");
    assert_eq!(reads_of(&rpc, "SWAP"), 1, "by the scan");
}

/// The same hinted transaction, kept, when the scan's page does not reach
/// `base.slot` (spec §1.9 Hint, Scan, Re-base): nothing is scanned, the
/// order is left to its open submit, and `base` moves to the read, whose
/// head is past the swap's line. Once the submit is applied its entry holds
/// more than rests, and the kept swap, handed over again, gives nothing: its
/// line is below the head. The next settle re-bases on the read, and the
/// entry does not differ from it past that: its `remaining` is the read's,
/// one `OrderStatusReport` says so, and no `OrderFilled` is emitted.
#[tokio::test(start_paused = true)]
async fn a_hinted_fill_kept_past_a_settle_that_holds_its_line_ends_in_the_re_base() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The submit's own poll sees it confirmed 12 s in.
    let (client, mut rx, _cache, feed) = hinted_with_a_submit_confirmed_late(&rpc, &[], 24).await;
    let swap = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
    landed(&rpc, "SWAP", 906, swap.clone());
    assert!(feed.notify("SWAP", 906, swap));
    let mut entries = vec![("SWAP".to_string(), 906, None)];
    entries.extend((1..HISTORY_SCAN_MAX).map(|i| (format!("OTHER{i}"), 906, None)));
    rpc.set_signatures(&instr0_pubkey(), entries);
    script_order_state(&rpc, &primary, 910, 5_006, &[(700, 0, 60_000_000, PX_RAW)]);

    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert!(drained_orders(&mut rx).is_empty());
    assert_eq!(client.table().base[&0], (910, 5_006));
    assert_eq!(client.table().entries, BTreeMap::new());

    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(shape(&events), [("Accepted", vid(700))]);
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-700".to_string(),
            Some("O-LATE".to_string()),
            OrderStatus::PartiallyFilled,
            "0.100000000".to_string(),
            "0.040000000".to_string()
        )
    );
    assert_eq!(
        client.table().entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 60_000_000)
    );
    let swap_reads = |rpc: &ScriptedRpc| {
        let calls = rpc.transaction_calls();
        calls.iter().filter(|s| *s == "SWAP").count()
    };
    assert_eq!(swap_reads(&rpc), 0, "taken from its notification");
    tokio::time::sleep(3 * PASS).await;
    assert_eq!(swap_reads(&rpc), 0);
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
}

/// Spec §1.9 Hint and Apply, on an instrument `connect` read no order state
/// of: the wallet rests nothing there and its ClientPrimary holds no
/// `SpotOrders` row. Another party's swap fills all of the order the client
/// just sent, and the swap's notification is read before the submit's own
/// poll applies the submit: its line names no entry while the instrument has
/// that open submit, and the swap stays unapplied, kept. The poll then
/// applies the submit, which gives the instrument its `base`, and the kept
/// swap after it: the order's one maker `OrderFilled`, and the entry goes,
/// with no order-state read and no scan.
#[tokio::test(start_paused = true)]
async fn a_hinted_fill_read_before_its_submit_on_an_instrument_connect_did_not_read_is_applied_after_the_submit(
) {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let spot = spot_id().await;
    script_order_state(&rpc, &primary, 900, 5_000, &[]);
    // The submit's own poll sees it confirmed at its third status read.
    let mut late = SendScript::confirmed(905, resting_logs(700, 0, PX_RAW));
    late.status = Seq::of([None, None, Some(confirmed_status(905, None))]);
    rpc.set_send_scripts(vec![late]);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    assert_eq!(rpc.order_state_reads(), 0, "no order state");

    submit(&client, &cache, &gtc("O-LATE", spot, OrderSide::Buy));
    eventually(|| rpc.sent().len() == 1).await;
    let submit_signature = tx_signature(&rpc.sent()[0]);
    let swap = swap_logs(700, 0, QTY_RAW, 56, 5_002, false);
    landed(&rpc, "SWAP", 906, swap.clone());
    page(&rpc, &[("SWAP", 906), (&submit_signature, 905)]);
    assert!(feed.notify("SWAP", 906, swap));
    tokio::time::sleep(A_LITTLE).await;
    assert_eq!(
        rpc.transaction_calls(),
        Vec::<String>::new(),
        "taken from its notification"
    );
    assert_eq!(client.table().entries, BTreeMap::new(), "and not applied");

    // A second in, the poll's third status read: the submit, then the swap.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(
        shape(&events),
        [
            ("Submitted", None),
            ("Accepted", vid(700)),
            ("Filled", vid(700))
        ],
        "signature pages read: {}",
        rpc.calls(Method::GetSignaturesForAddress)
    );
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5003-M",
            "0.100000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(events[2].client_order_id(), ClientOrderId::from("O-LATE"));
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(client.table().entries, BTreeMap::new());
    assert_eq!(
        (
            rpc.order_state_reads(),
            rpc.calls(Method::GetSignaturesForAddress)
        ),
        (0, 0)
    );

    // Nothing rests and no row is left: no read is due, nothing more.
    script_order_state(&rpc, &primary, 910, 5_006, &[]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
    assert_eq!(reads_of(&rpc, "SWAP"), 0);
}

/// Spec §1.9 Read, Table, Apply, Settle and Scan, with no hint, on an
/// instrument that left the read set. The entry from the read at `connect`
/// (`base = (900, 5 000)`) goes by the client's own cancel, and the wallet
/// holds no orders row after it: no read is due of the instrument, which
/// has no open submit. A page of other transactions on the instrument
/// later, a new order rests, and another party's swap fills all of it
/// before the first order-state read after it; its notification never
/// comes. That read holds no order: the scan of the instrument's signature
/// page applies the swap, the order's one maker `OrderFilled`. In the
/// second case the account read after the cancel still finds the row, so
/// one more read of the instrument is taken, which finds none and is left
/// unsettled. The swap leaves the row, so the instrument stays in the read
/// set: a third order, filled the same way, is one maker `OrderFilled`
/// too. From the cancel on no warn is logged: no read is dropped as behind
/// the base and no scan refused.
#[tokio::test(start_paused = true)]
async fn a_whole_fill_no_hint_named_after_the_instrument_left_the_read_set_is_one_order_filled() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for read_left in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (mut client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
        capture_logs();
        let place = SpotPlaceOrderReport {
            ioc: 0,
            order_id: 701,
            seq_no: 6_000,
            ..place_report(QTY_RAW)
        };
        let new = SpotNewOrderReport {
            seq_no: 6_001,
            ..new_order_report(QTY_RAW)
        };
        let next = program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)]);
        // Twice the quantity: identical orders sign identical transactions.
        let place = SpotPlaceOrderReport {
            order_id: 702,
            qty: 2 * QTY_RAW,
            seq_no: 6_010,
            ..place
        };
        let new = SpotNewOrderReport {
            qty: 2 * QTY_RAW,
            seq_no: 6_011,
            ..new
        };
        let third = program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)]);
        rpc.set_send_scripts(vec![
            cancel_script(),
            SendScript::confirmed(TX_SLOT + 10, next),
            SendScript::confirmed(TX_SLOT + 20, third),
        ]);

        // The cancel takes the entry off; no orders row is left, or one
        // that the next read finds gone.
        if read_left {
            script_order_state_row_kept(&rpc, &primary, 905, 5_001, &[]);
        } else {
            script_order_state(&rpc, &primary, 905, 5_001, &[]);
        }
        client
            .cancel_order(cancel(spot, "O-REST", vid(700)))
            .unwrap();
        let events = order_events(&mut rx, 1).await;
        assert_eq!(shape(&events), [("Canceled", vid(700))]);
        script_order_state(&rpc, &primary, 906, 5_002, &[]);
        tokio::time::sleep(3 * PASS).await;
        assert!(client.table().entries.is_empty());
        let reads = 1 + u64::from(read_left);
        assert_eq!(rpc.order_state_reads(), reads, "{read_left}");

        // A full page of the instrument's transactions after the base, the
        // swap newest.
        let mut entries = vec![("SWAP".to_owned(), TX_SLOT + 12, None)];
        let slot = |i: usize| TX_SLOT + 10 - u64::try_from(i).expect("index");
        entries.extend((1..HISTORY_SCAN_MAX).map(|i| (format!("OTHER{i}"), slot(i), None)));
        rpc.set_signatures(&instr0_pubkey(), entries.clone());
        landed(
            &rpc,
            "SWAP",
            TX_SLOT + 12,
            swap_logs(701, 0, QTY_RAW, 56, 6_002, false),
        );
        let order = gtc("O-NEXT", spot, OrderSide::Buy);
        let events = submit_cached(&client, &mut rx, &cache, &order).await;
        assert_eq!(
            shape(&events),
            [("Submitted", None), ("Accepted", vid(701))]
        );
        // The swap took the order off; the row stays.
        script_order_state_row_kept(&rpc, &primary, TX_SLOT + 15, 6_006, &[]);
        tokio::time::sleep(2 * PASS + A_LITTLE).await;

        let warned: Vec<String> = captured_logs()
            .into_iter()
            .filter(|(level, msg)| *level == log::Level::Warn && msg.contains("scan of"))
            .map(|(_, msg)| msg)
            .collect();
        let events = drained_orders(&mut rx);
        assert_eq!(
            shape(&events),
            [("Filled", vid(701))],
            "{read_left}: signature pages read: {}, warned: {warned:?}, re-base errors: {:?}",
            rpc.calls(Method::GetSignaturesForAddress),
            errors_holding("re-base")
        );
        assert_eq!(
            fills_shown(&events),
            [maker_usdc(
                "0-6003-M",
                "0.100000000",
                PX,
                "-0.00005600 USDC"
            )]
        );
        assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-NEXT"));
        assert!(client.table().entries.is_empty());

        entries.insert(0, ("SWAP2".to_owned(), TX_SLOT + 22, None));
        entries.truncate(HISTORY_SCAN_MAX);
        rpc.set_signatures(&instr0_pubkey(), entries);
        landed(
            &rpc,
            "SWAP2",
            TX_SLOT + 22,
            swap_logs(702, 0, 2 * QTY_RAW, 56, 6_012, false),
        );
        let qty = Quantity::from("0.200000000");
        let order = limit(
            "O-THIRD",
            spot,
            OrderSide::Buy,
            qty,
            TimeInForce::Gtc,
            NO_FLAGS,
        );
        let events = submit_cached(&client, &mut rx, &cache, &order).await;
        assert_eq!(
            shape(&events),
            [("Submitted", None), ("Accepted", vid(702))]
        );
        script_order_state_row_kept(&rpc, &primary, TX_SLOT + 25, 6_016, &[]);
        tokio::time::sleep(2 * PASS + A_LITTLE).await;
        let events = drained_orders(&mut rx);
        assert_eq!(shape(&events), [("Filled", vid(702))], "{read_left}");
        assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-THIRD"));
        let warned: Vec<String> = captured_logs()
            .into_iter()
            .filter(|(level, _)| *level == log::Level::Warn)
            .map(|(_, msg)| msg)
            .collect();
        assert_eq!(
            warned,
            Vec::<String>::new(),
            "{read_left}: no warn, from the cancel on"
        );
        client.disconnect().await.unwrap();
    }
}

/// The logs of our resting bid `order_id` of `qty` at `PX`: its place
/// report at `seq_no` and its new-order report at `seq_no + 1`.
fn resting_at(order_id: i64, qty: i64, seq_no: i64) -> Vec<String> {
    let place = SpotPlaceOrderReport {
        ioc: 0,
        order_id,
        seq_no,
        ..place_report(qty)
    };
    let new = SpotNewOrderReport {
        seq_no: seq_no + 1,
        ..new_order_report(qty)
    };
    program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)])
}

/// Spec §1.9 Apply, Hint, Settle and Scan, with two submits applied out of
/// chain order on an instrument with no `base` and no entry. Bid A (`O-A`,
/// venue order 700, 0.1) lands at slot 905 with its `N` at 50; bid B
/// (`O-B`, 701, 0.2) at 907 with its `N` at 60; B's poll resolves first, A's
/// two seconds later. Another party's transaction at slot 906, between the
/// two on chain, takes all of A off the book: in the first two cases a swap
/// that fills it (`seq_no` 55), named by its hint, or by no hint and found
/// by the scan; in the third a program revoke (`seq_no` 55), named by its
/// hint. Each is A's one `OrderFilled`, maker, or its `OrderCanceled`, and
/// B rests untouched.
#[tokio::test(start_paused = true)]
async fn a_line_of_the_earlier_of_two_orders_applied_out_of_chain_order_is_its_event() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for case in ["fill by hint", "fill by scan", "revoke by hint"] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        script_order_state(&rpc, &primary, 900, 5_000, &[]);
        let mut a = SendScript::confirmed(905, resting_at(700, QTY_RAW, 49));
        a.status = Seq::of([None, None, None, None, Some(confirmed_status(905, None))]);
        let b = SendScript::confirmed(907, resting_at(701, 2 * QTY_RAW, 59));
        rpc.set_send_scripts(vec![a, b]);
        let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
        client.connect().await.expect("connect");
        drain(&mut rx);
        capture_logs();
        submit(&client, &cache, &gtc("O-A", spot, OrderSide::Buy));
        eventually(|| rpc.sent().len() == 1).await;
        let qty = Quantity::from("0.200000000");
        let order = limit("O-B", spot, OrderSide::Buy, qty, TimeInForce::Gtc, NO_FLAGS);
        submit(&client, &cache, &order);
        eventually(|| rpc.sent().len() == 2).await;
        tokio::time::sleep(Duration::from_millis(3_000)).await;
        assert_eq!(
            shape(&drained_orders(&mut rx)),
            [
                ("Submitted", None),
                ("Submitted", None),
                ("Accepted", vid(701)),
                ("Accepted", vid(700))
            ],
            "{case}: B applied first"
        );

        let head = PlaceSwapOrderReport {
            tag: log_type::SWAP_ORDER,
            instr_id: InstrId(0),
            seq_no: 54,
            ..Default::default()
        };
        let revoke = SpotOrderRevokeReport {
            tag: log_type::SPOT_ORDER_REVOKE,
            client_id: ClientId(65),
            order_id: 700,
            qty: QTY_RAW,
            seq_no: 55,
            ..Default::default()
        };
        let logs = match case {
            "revoke by hint" => {
                program_data_lines(&[bytemuck::bytes_of(&head), bytemuck::bytes_of(&revoke)])
            }
            _ => swap_logs(700, 0, QTY_RAW, 56, 54, false),
        };
        landed(&rpc, "TAKER", 906, logs.clone());
        page(&rpc, &[("TAKER", 906)]);
        script_order_state(&rpc, &primary, 910, 61, &[(701, 0, 2 * QTY_RAW, PX_RAW)]);
        if case != "fill by scan" {
            assert!(feed.notify("TAKER", 906, logs));
        }
        tokio::time::sleep(2 * PASS + A_LITTLE).await;

        let (reports, events) = drained_reports(&mut rx);
        let expected = match case {
            "revoke by hint" => "Canceled",
            _ => "Filled",
        };
        assert_eq!(
            shape(&events),
            [(expected, vid(700))],
            "{case}: signature pages read: {}, base: {:?}, reports: {reports:?}, re-base errors: \
             {:?}",
            rpc.calls(Method::GetSignaturesForAddress),
            client.table().base,
            errors_holding("re-base")
        );
        assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-A"));
        if expected == "Filled" {
            assert_eq!(
                fills_shown(&events),
                [maker_usdc("0-55-M", "0.100000000", PX, "-0.00005600 USDC")]
            );
        }
        assert!(reports.is_empty(), "{case}: {reports:?}");
        let left: Vec<_> = client.table().entries.into_keys().collect();
        assert_eq!(left, [(0, 701)], "{case}");
        client.disconnect().await.unwrap();
    }
}

/// Spec §1.9 Apply: a transaction is applied once, by signature. One swap
/// is applied by its hint, from its notification; the scan that a second,
/// unhinted swap brings about finds both in its window and reads and
/// applies the second only.
#[tokio::test(start_paused = true)]
async fn the_same_transaction_by_hint_and_by_scan_gives_one_fill() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let first = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FIRST", 905, first.clone());
    landed(
        &rpc,
        "SECOND",
        906,
        swap_logs(700, 0, 20_000_000, 112, 5_004, false),
    );
    assert!(feed.notify("FIRST", 905, first));
    page(&rpc, &[("SECOND", 906), ("FIRST", 905)]);
    script_order_state(&rpc, &primary, 910, 5_008, &[(700, 0, 30_000_000, PX_RAW)]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;

    let events = drained_orders(&mut rx);
    assert_eq!(
        fills_shown(&events),
        [
            maker_usdc("0-5001-M", "0.010000000", PX, "-0.00005600 USDC"),
            maker_usdc("0-5005-M", "0.020000000", PX, "-0.00011200 USDC"),
        ]
    );
    assert_eq!(rpc.transaction_calls(), ["SECOND"]);
    assert_eq!(client.table().entries[&(0, 700)].remaining, 30_000_000);
    assert_eq!(client.table().base[&0], (910, 5_008));
}

/// A fill of a held order, read before the order's own submit is applied
/// (spec §1.9 Apply). The mass cancel of the ledger is applied first and
/// names order 700, which is no entry yet: it is held, with the 0.06 its
/// line says was left of it. Another party's swap had filled 0.04 of 700
/// before that cancel; its hint finds no entry and keeps it, the submit
/// being open. The submit, applied last, placed 0.1 and left 0.1 resting:
/// more than the cancel's line left. `OrderAccepted`, then the order's
/// report, `CANCELED` with 0.04 filled, in the `OrderCanceled`'s place, and
/// no entry: the node books the fill from that report, once. The kept swap,
/// handed over again, still names no entry, and no submit is open: it is
/// left for the scan. The table then agrees with the read, no scan runs, and
/// nothing reports the fill again.
#[tokio::test(start_paused = true)]
async fn a_fill_of_a_held_order_reaches_the_node_by_the_report_of_its_cancel() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // Bid 699 rests; the submit of 700 is confirmed 7 s in.
    let resting = [(699, 0, QTY_RAW, PX_RAW)];
    let (client, mut rx, _cache, feed) =
        hinted_with_a_submit_confirmed_late(&rpc, &resting, 14).await;
    rpc.set_send_scripts(vec![
        SendScript::default(),
        SendScript::confirmed(907, mass_cancel_logs(&[(699, QTY_RAW), (700, 60_000_000)])),
    ]);
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    let events = order_events(&mut rx, 1).await;
    assert_eq!(shape(&events), [("Canceled", vid(699))]);
    let held = BTreeMap::from([((0, 700), (60_000_000, 31))]);
    assert_eq!(client.table().canceled, held, "held, with what was left");

    let swap = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
    landed(&rpc, "SWAP", 906, swap.clone());
    assert!(feed.notify("SWAP", 906, swap));
    page(&rpc, &[("SWAP", 906)]);
    script_order_state_row_kept(&rpc, &primary, 910, 5_010, &[]);
    tokio::time::sleep(3 * PASS + A_LITTLE).await;

    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(shape(&events), [("Accepted", vid(700))]);
    assert_eq!(reports.len(), 1, "{reports:?}");
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-700".to_string(),
            Some("O-LATE".to_string()),
            OrderStatus::Canceled,
            "0.100000000".to_string(),
            "0.040000000".to_string()
        )
    );
    assert_eq!(
        (reports[0].order_side, reports[0].price),
        (Some(OrderSide::Buy), Some(Price::from(PX)))
    );
    let swap_reads = |rpc: &ScriptedRpc| {
        let calls = rpc.transaction_calls();
        calls.iter().filter(|s| *s == "SWAP").count()
    };
    assert_eq!(swap_reads(&rpc), 0, "taken from its notification, and left");
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0, "no scan");
    let table = client.table();
    assert!(table.entries.is_empty() && table.canceled.is_empty());
    assert_eq!(table.base[&0], (911, 5_010), "two reads settled");
    assert_eq!(client.in_flight(), 0, "terminal");

    // The fill's own transaction, named again: no entry, nothing.
    let again = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
    assert!(feed.notify("SWAP", 906, again));
    tokio::time::sleep(2 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
    let fills = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert!(fills.is_empty(), "{fills:?}");
}

/// Spec §1.9 Hint and Apply: another party's swap fills all but 10 raw units
/// of the order the client just sent, and the venue removes what is left in
/// the same transaction (its tag-14 line). The swap's notification is read
/// before the submit's own poll applies the submit: its lines name no entry
/// while the instrument has that open submit, and the swap is kept. The poll
/// applies the submit, and the kept swap after it: `OrderAccepted`, the
/// line's maker `OrderFilled` with its trade id and rebate, then
/// `OrderCanceled`, and no entry. One account-state read follows the
/// events; no order-state read and no scan.
#[tokio::test(start_paused = true)]
async fn a_partial_fill_and_its_removal_hinted_before_the_submit_is_applied_follow_the_accept() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The submit's own poll sees it confirmed a second in.
    let (client, mut rx, _cache, feed) = hinted_with_a_submit_confirmed_late(&rpc, &[], 2).await;
    let infos = order_state_accounts().await[2].clone();
    let order_state_reads = rpc.order_state_reads();
    let swap = swap_logs_leaving(700, 0, QTY_RAW - 10, 56, 5_002, Some(10));
    landed(&rpc, "SWAP", 905, swap.clone());
    assert!(feed.notify("SWAP", 905, swap));
    tokio::time::sleep(A_LITTLE).await;
    assert_eq!(reads_of(&rpc, "SWAP"), 0, "taken from its notification");
    assert!(drained_orders(&mut rx).is_empty(), "and not applied");
    let reads_before = rpc.account_state_calls().len();

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let events = drained_orders(&mut rx);
    assert_eq!(
        shape(&events),
        [
            ("Accepted", vid(700)),
            ("Filled", vid(700)),
            ("Canceled", vid(700))
        ]
    );
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5003-M",
            "0.099999990",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert!(events
        .iter()
        .all(|e| e.client_order_id() == ClientOrderId::from("O-LATE")));
    assert!(client.table().entries.is_empty());
    assert_eq!(
        rpc.account_state_calls()[reads_before..],
        [vec![primary.clone()], vec![primary, infos]],
        "one account-state read, its two rounds"
    );
    assert_eq!(rpc.order_state_reads(), order_state_reads);
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0);
    assert_eq!(reads_of(&rpc, "SWAP"), 0);
}

/// Spec §1.9 Hint and Apply, with two submits in flight on an instrument with
/// no `base` and no entry, as a strategy quoting a bid and an ask sends them:
/// A (`O-A`, venue order 700, 0.1) lands at slot 905 with its `N` at 50, B
/// (`O-B`, 701, 0.2) at 906 with its `N` at 60. Another party's swap fills
/// 0.04 of A: after B on chain, or in A's slot between the two. Its
/// notification is read while both submits are open: kept. B's poll applies
/// B first, `base = (905, 60)`, and the swap stays kept: A is open. A's poll
/// applies A, which lowers `base` to `(904, 50)`, and the swap after it: A's
/// one maker `OrderFilled`, whichever side of B's `N` its line stands. A
/// later settle, brought about by an unhinted fill of B, scans: it applies
/// that fill, and not the swap again.
#[tokio::test(start_paused = true)]
async fn a_hinted_fill_of_the_earlier_of_two_submits_in_flight_is_applied_after_that_submit() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for (case, slot, seq_no) in [("after both", 907, 70), ("between, in A's slot", 905, 54)] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        script_order_state(&rpc, &primary, 900, 5_000, &[]);
        let mut a = SendScript::confirmed(905, resting_at(700, QTY_RAW, 49));
        a.status = Seq::of([None, None, None, None, Some(confirmed_status(905, None))]);
        let mut b = SendScript::confirmed(906, resting_at(701, 2 * QTY_RAW, 59));
        b.status = Seq::of([None, Some(confirmed_status(906, None))]);
        rpc.set_send_scripts(vec![a, b]);
        let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
        client.connect().await.expect("connect");
        drain(&mut rx);
        submit(&client, &cache, &gtc("O-A", spot, OrderSide::Buy));
        eventually(|| rpc.sent().len() == 1).await;
        let qty = Quantity::from("0.200000000");
        let order = limit("O-B", spot, OrderSide::Buy, qty, TimeInForce::Gtc, NO_FLAGS);
        submit(&client, &cache, &order);
        eventually(|| rpc.sent().len() == 2).await;
        let swap = swap_logs(700, 0, 40_000_000, 56, seq_no, false);
        landed(&rpc, "SWAP", slot, swap.clone());
        assert!(feed.notify("SWAP", slot, swap));

        // Half a second in, B's poll applies B.
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert_eq!(
            shape(&drained_orders(&mut rx)),
            [
                ("Submitted", None),
                ("Submitted", None),
                ("Accepted", vid(701))
            ],
            "{case}"
        );
        assert_eq!(client.table().base[&0], (905, 60), "{case}");

        // Two seconds in, A's poll applies A, then the kept swap.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let events = drained_orders(&mut rx);
        assert_eq!(
            shape(&events),
            [("Accepted", vid(700)), ("Filled", vid(700))],
            "{case}"
        );
        let trade_id = format!("0-{}-M", seq_no + 1);
        assert_eq!(
            fills_shown(&events),
            [maker_usdc(&trade_id, "0.040000000", PX, "-0.00005600 USDC")],
            "{case}"
        );
        assert_eq!(events[1].client_order_id(), ClientOrderId::from("O-A"));
        let table = client.table();
        assert_eq!(table.base[&0], (904, 50), "{case}");
        assert_eq!(
            table.entries[&(0, 700)],
            entry(0, PX_RAW, QTY_RAW, 60_000_000),
            "{case}"
        );
        assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0, "{case}");

        // An unhinted fill of B, then a read that differs from the table.
        let (a_sig, b_sig) = (tx_signature(&rpc.sent()[0]), tx_signature(&rpc.sent()[1]));
        landed(
            &rpc,
            "OTHER",
            908,
            swap_logs(701, 0, 50_000_000, 56, 80, false),
        );
        let mut listed = [
            ("OTHER", 908),
            ("SWAP", slot),
            (b_sig.as_str(), 906),
            (a_sig.as_str(), 905),
        ];
        listed.sort_by_key(|(_, slot)| std::cmp::Reverse(*slot));
        page(&rpc, &listed);
        let resting = [(700, 0, 60_000_000, PX_RAW), (701, 0, 150_000_000, PX_RAW)];
        script_order_state(&rpc, &primary, 910, 90, &resting);
        tokio::time::sleep(2 * PASS + A_LITTLE).await;
        let events = drained_orders(&mut rx);
        assert_eq!(
            fills_shown(&events),
            [maker_usdc("0-81-M", "0.050000000", PX, "-0.00005600 USDC")],
            "{case}"
        );
        assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1, "{case}");
        assert_eq!(reads_of(&rpc, "SWAP"), 0, "{case}: never read");
        assert_eq!(client.table().base[&0], (910, 90), "{case}");
        client.disconnect().await.unwrap();
    }
}

/// Spec §1.9 Hint and Apply: one swap fills our resting bid 699 and the
/// order 700 the client just sent, whose submit is not applied yet. Its line
/// of 700 names no entry while the instrument has that open submit: the
/// whole swap is kept, its line of 699 with it. The poll applies the submit,
/// and the swap after it: 699's maker `OrderFilled`, then 700's, in log
/// order.
#[tokio::test(start_paused = true)]
async fn a_swap_filling_a_resting_order_and_one_in_flight_is_applied_whole_after_the_submit() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting = [(699, 0, QTY_RAW, PX_RAW)];
    // The submit of 700 is confirmed a second in.
    let (client, mut rx, _cache, feed) =
        hinted_with_a_submit_confirmed_late(&rpc, &resting, 2).await;
    let head = PlaceSwapOrderReport {
        tag: log_type::SWAP_ORDER,
        instr_id: InstrId(0),
        seq_no: 5_002,
        ..Default::default()
    };
    let fill = |order_id: i64, qty: i64, seq_no: i64| SpotFillOrderReport {
        tag: log_type::SPOT_FILL_ORDER,
        side: 0,
        client_id: ClientId(65),
        order_id,
        qty,
        price: PX_RAW,
        rebates: 56,
        seq_no,
        ..Default::default()
    };
    let (of_699, of_700) = (fill(699, 30_000_000, 5_003), fill(700, 20_000_000, 5_004));
    let logs = program_data_lines(&[
        bytemuck::bytes_of(&head),
        bytemuck::bytes_of(&of_699),
        bytemuck::bytes_of(&of_700),
    ]);
    landed(&rpc, "SWAP", 906, logs.clone());
    assert!(feed.notify("SWAP", 906, logs));
    tokio::time::sleep(A_LITTLE).await;
    assert_eq!(reads_of(&rpc, "SWAP"), 0, "taken from its notification");
    assert!(drained_orders(&mut rx).is_empty(), "kept whole");
    assert_eq!(client.table().entries[&(0, 699)].remaining, QTY_RAW);

    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let events = drained_orders(&mut rx);
    assert_eq!(
        shape(&events),
        [
            ("Accepted", vid(700)),
            ("Filled", vid(699)),
            ("Filled", vid(700))
        ]
    );
    assert_eq!(
        fills_shown(&events),
        [
            maker_usdc("0-5003-M", "0.030000000", PX, "-0.00005600 USDC"),
            maker_usdc("0-5004-M", "0.020000000", PX, "-0.00005600 USDC"),
        ]
    );
    assert_eq!(
        (events[1].client_order_id(), events[2].client_order_id()),
        (ClientOrderId::from("O-699"), ClientOrderId::from("O-LATE"))
    );
    let table = client.table();
    assert_eq!(table.entries[&(0, 699)].remaining, 70_000_000);
    assert_eq!(table.entries[&(0, 700)].remaining, 80_000_000);
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0);
}

/// Spec §1.9 Hint, Apply, Settle and Scan: a hinted fill of an order whose
/// submit then makes no entry. The swap is handed over from its
/// notification while the submit is open: kept, nothing left for the scan
/// yet. The submit's outcome makes no entry:
/// the anomaly row (its `N` is not what its `P` left), or `Expired`. No
/// submit is open on the instrument after it: the swap is left for the scan
/// then, and the outcome is the one the client had with no hint. On the
/// anomaly row the next settle's scan reads and applies the swap, whose line
/// names no entry, and the re-base makes the order an entry for what rests:
/// its one status report, 0.04 filled. Expired, the order is canceled with
/// no venue order id, and nothing else is emitted.
#[tokio::test(start_paused = true)]
async fn a_hinted_fill_kept_for_a_submit_that_makes_no_entry_is_left_for_the_scan_at_its_outcome() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for case in ["anomaly", "expired"] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        script_order_state_row_kept(&rpc, &primary, 900, 5_000, &[]);
        // Each outcome a second in.
        let late = if case == "anomaly" {
            let place = SpotPlaceOrderReport {
                ioc: 0,
                ..place_report(QTY_RAW)
            };
            let new = new_order_report(QTY_RAW / 2);
            let logs = program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)]);
            let mut late = SendScript::confirmed(905, logs);
            late.status = Seq::of([None, None, Some(confirmed_status(905, None))]);
            late
        } else {
            let height = |past| (SLOT_A, BLOCKHASH_LVBH + past);
            SendScript {
                epoch: Seq::of([height(0), height(0), height(1)]),
                ..SendScript::expires()
            }
        };
        rpc.set_send_scripts(vec![late]);
        let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
        client.connect().await.expect("connect");
        drain(&mut rx);
        capture_logs();
        submit(&client, &cache, &gtc("O-LATE", spot, OrderSide::Buy));
        eventually(|| rpc.sent().len() == 1).await;
        let submit_signature = tx_signature(&rpc.sent()[0]);
        let swap = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
        landed(&rpc, "SWAP", 906, swap.clone());
        assert!(feed.notify("SWAP", 906, swap));
        let left_for_the_scan = || {
            let logs = captured_logs();
            let left = logs.iter().filter(|(level, msg)| {
                *level == log::Level::Info && msg.contains("SWAP") && msg.contains("for the scan")
            });
            left.count()
        };
        tokio::time::sleep(A_LITTLE).await;
        assert_eq!(
            reads_of(&rpc, "SWAP"),
            0,
            "{case}: taken from its notification"
        );
        assert_eq!(
            left_for_the_scan(),
            0,
            "{case}: kept while the submit is open"
        );

        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let expected = match case {
            "anomaly" => ("Accepted", vid(700)),
            _ => ("Canceled", None),
        };
        assert_eq!(
            shape(&drained_orders(&mut rx)),
            [("Submitted", None), expected],
            "{case}"
        );
        assert_eq!(left_for_the_scan(), 1, "{case}: left at the outcome");
        assert!(client.table().entries.is_empty(), "{case}");

        if case == "anomaly" {
            page(&rpc, &[("SWAP", 906), (&submit_signature, 905)]);
            let resting = [(700, 0, 60_000_000, PX_RAW)];
            script_order_state(&rpc, &primary, 910, 5_006, &resting);
        }
        tokio::time::sleep(2 * PASS + A_LITTLE).await;
        let (reports, events) = drained_reports(&mut rx);
        assert!(events.is_empty(), "{case}: {events:?}");
        if case == "anomaly" {
            assert_eq!(reports.len(), 1, "{reports:?}");
            assert_eq!(
                report_shown(&reports[0]),
                (
                    "0-700".to_string(),
                    Some("O-LATE".to_string()),
                    OrderStatus::PartiallyFilled,
                    "0.100000000".to_string(),
                    "0.040000000".to_string()
                )
            );
            assert_eq!(reads_of(&rpc, "SWAP"), 1, "by the scan");
        } else {
            assert!(reports.is_empty(), "{reports:?}");
            assert_eq!(reads_of(&rpc, "SWAP"), 0);
            // Named again with no submit open: left for the scan at once.
            let again = swap_logs(700, 0, 40_000_000, 56, 5_002, false);
            assert!(feed.notify("SWAP", 906, again));
            tokio::time::sleep(A_LITTLE).await;
            assert_eq!(reads_of(&rpc, "SWAP"), 0);
            assert_eq!(left_for_the_scan(), 2, "{case}: left at its hand-over");
        }
        client.disconnect().await.unwrap();
    }
}

/// Spec §1.9 Hint, §4: the hint keeps `HINT_KEPT_MAX` transactions at most.
/// One more fill than that of the order the client just sent is handed over
/// before its submit is applied, each in its own transaction, from its
/// notification and with no read: the last one kept
/// takes the place of the first, which is left for the scan. The submit's
/// poll applies the submit, and the kept fills after it, in the order they
/// were kept: one maker `OrderFilled` each, and none of the first.
#[tokio::test(start_paused = true)]
async fn the_hint_keeps_hint_kept_max_transactions_at_most() {
    assert_eq!(HINT_KEPT_MAX, 64);
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // The submit's own poll sees it confirmed two seconds in.
    let (client, mut rx, _cache, feed) = hinted_with_a_submit_confirmed_late(&rpc, &[], 4).await;
    capture_logs();
    let each = 1_000_000;
    let seq_no = |i: usize| 5_002 + 4 * i64::try_from(i).expect("index");
    for i in 0..=HINT_KEPT_MAX {
        let (signature, slot) = (format!("SWAP{i}"), 906 + u64::try_from(i).expect("index"));
        let swap = swap_logs(700, 0, each, 56, seq_no(i), false);
        landed(&rpc, &signature, slot, swap.clone());
        assert!(feed.notify(&signature, slot, swap));
    }
    tokio::time::sleep(A_LITTLE).await;
    assert_eq!(rpc.transaction_calls().len(), 0, "none read");
    assert!(drained_orders(&mut rx).is_empty(), "none applied");
    let left: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Info && msg.contains("for the scan"))
        .map(|(_, msg)| msg)
        .collect();
    assert_eq!(left.len(), 1, "{left:?}");
    assert!(left[0].contains("SWAP0 "), "{left:?}");

    tokio::time::sleep(Duration::from_millis(2_500)).await;
    let events = drained_orders(&mut rx);
    assert_eq!(shape(&events[..1]), [("Accepted", vid(700))]);
    let filled: Vec<String> = fills_shown(&events).into_iter().map(|f| f.0).collect();
    let kept: Vec<String> = (1..=HINT_KEPT_MAX)
        .map(|i| format!("0-{}-M", seq_no(i) + 1))
        .collect();
    assert_eq!(filled, kept);
    let applied = each * i64::try_from(HINT_KEPT_MAX).expect("bound");
    assert_eq!(
        client.table().entries[&(0, 700)].remaining,
        QTY_RAW - applied
    );
}

/// Spec Invariant 17: the task that reads the notifications and each
/// hint's read and hand-over are the session's. `disconnect` stops them,
/// and `connect` subscribes anew.
#[tokio::test(start_paused = true)]
async fn the_hint_tasks_stop_at_disconnect_and_connect_subscribes_again() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let lines = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    // A hint, its log cut, whose transaction its notified read does not
    // find: its next read waits a poll interval.
    assert_eq!(WAKE_REREADS, 3);
    let read = (905, None, cut(lines.clone()), venue_invocations(&lines));
    rpc.set_transaction("SWAP", Seq::of([None, None, None, None, Some(read)]));
    assert!(feed.notify("SWAP", 905, cut(lines.clone())));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(client.task_count(), HINTED_TASKS + 1);

    client.disconnect().await.unwrap();
    assert_eq!(client.task_count(), 0);
    eventually(|| !feed.open()).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(rpc.transaction_calls(), ["SWAP"; 4], "the read was aborted");
    assert!(drained_orders(&mut rx).is_empty());

    // After it, a full notification of the same transaction: handed over
    // with no read.
    client.connect().await.expect("reconnect");
    assert_eq!((feed.subscriptions(), feed.open()), (2, true));
    assert!(feed.notify("SWAP", 905, lines));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Filled", vid(700))]);
    assert_eq!(rpc.transaction_calls(), ["SWAP"; 4], "no fifth read");
}

// ── Client: a notification goes to the poll of its transaction (spec §1.6 step 7, §1.9 Hint) ──

/// A connected client that takes hints, with `order` submitted and sent as
/// send 0, answered by `script`: the client, and the signature, once its
/// poll's first status read is made. That read was made 5 ms before this
/// returns; the pause after it ends 495 ms after it returns.
async fn hinted_with_a_poll(
    rpc: &Arc<ScriptedRpc>,
    script: SendScript,
    order: &OrderAny,
) -> (Hinted, String) {
    rpc.set_send_scripts(vec![script]);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit(&client, &cache, order);
    eventually(|| rpc.calls(Method::GetSignatureStatus) == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    ((client, rx, cache, feed), signature)
}

/// [`hinted_with_a_poll`], returning once `order`'s transaction is sent,
/// before its poll's first read: the send was made 5 ms before this
/// returns, or its reply is awaited.
async fn hinted_and_sent(
    rpc: &Arc<ScriptedRpc>,
    script: SendScript,
    order: &OrderAny,
) -> (Hinted, String) {
    rpc.set_send_scripts(vec![script]);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit(&client, &cache, order);
    eventually(|| rpc.sent().len() == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    ((client, rx, cache, feed), signature)
}

/// `logs`, then the runtime's cut.
fn cut(logs: Vec<String>) -> Vec<String> {
    let mut logs = logs;
    logs.push(LOG_TRUNCATED.to_string());
    logs
}

/// Lets every task that is ready run, at the same virtual time give or take
/// a millisecond.
async fn ready_tasks_run() {
    tokio::time::sleep(Duration::from_millis(1)).await;
}

/// Spec §1.6 step 7, Pace: a notification of a sent transaction's signature
/// ends its poll's pause at once: the poll's first read comes then, not 500
/// ms after the read before it. It is a notified read, here empty:
/// `1 + WAKE_REREADS` `getTransaction` reads `WAKE_REREAD_MS` apart, then
/// the status read, and the pause after it is a whole one.
#[tokio::test(start_paused = true)]
async fn a_notification_of_a_sent_transaction_makes_its_next_read_at_once() {
    assert_eq!((WAKE_REREADS, WAKE_REREAD_MS), (3, 20));
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-WAKE", spot, qty());
    let ((_client, _rx, _cache, feed), signature) =
        hinted_with_a_poll(&rpc, pending_script(), &order).await;
    let t0 = tokio::time::Instant::now();
    tokio::time::sleep_until(t0 + Duration::from_millis(100)).await;
    assert_eq!(rpc.status_calls(&signature), 1);
    assert_eq!(reads_of(&rpc, &signature), 0);
    assert!(feed.notify(&signature, 905, Vec::new()));
    ready_tasks_run().await;
    assert_eq!(reads_of(&rpc, &signature), 1, "at once");
    assert_eq!(rpc.status_calls(&signature), 1);
    // The notified read's last read and the status read are at t0 + 160 ms.
    tokio::time::sleep_until(t0 + Duration::from_millis(165)).await;
    assert_eq!(reads_of(&rpc, &signature), 4);
    assert_eq!(rpc.status_calls(&signature), 2);
    // The next poll is at t0 + 660 ms, not at t0 + 495 ms, and no wake
    // started it: its status read, and no transaction read.
    tokio::time::sleep_until(t0 + Duration::from_millis(655)).await;
    assert_eq!(rpc.status_calls(&signature), 2, "a whole pause after it");
    tokio::time::sleep_until(t0 + Duration::from_millis(665)).await;
    assert_eq!(rpc.status_calls(&signature), 3);
    assert_eq!(reads_of(&rpc, &signature), 4);
}

/// Spec §1.6 step 7, Pace: with no notification, the first status read of
/// a sent transaction follows its send by `signature_poll_interval_ms` (500
/// ms by default), and the next one follows it by as much.
#[tokio::test(start_paused = true)]
async fn with_no_notification_the_first_status_read_follows_the_send_by_one_interval() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-WAKE", spot, qty());
    let (_hinted, signature) = hinted_and_sent(&rpc, pending_script(), &order).await;
    let t0 = tokio::time::Instant::now();
    for (at_ms, reads) in [(490, 0), (500, 1), (990, 1), (1_000, 2)] {
        tokio::time::sleep_until(t0 + Duration::from_millis(at_ms)).await;
        assert_eq!(rpc.status_calls(&signature), reads, "at {at_ms} ms");
    }
}

/// Spec §1.6 step 7, Invariant 4, §1.9 Apply: a notification of a sent
/// transaction of ours, full, is its poll's outcome: a resting GTC is
/// `OrderAccepted` with its entry and the `base` its slot gives, and the
/// order costs no status read, no `getTransaction` and no height read.
#[tokio::test(start_paused = true)]
async fn a_notified_transaction_of_ours_resolves_with_no_status_read_and_no_transaction_read() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = gtc("O-REST", spot, OrderSide::Buy);
    let ((client, mut rx, _cache, feed), signature) =
        hinted_and_sent(&rpc, pending_script(), &order).await;
    assert!(feed.notify(&signature, TX_SLOT, resting_logs(VID, 0, PX_RAW)));
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    let table = client.table();
    assert_eq!(table.entries, the_resting_entry());
    assert_eq!(table.base, BTreeMap::from([(0, (TX_SLOT - 1, 12))]));
    assert_eq!(client.in_flight(), 0, "terminal");
    assert_eq!(rpc.status_calls(&signature), 0);
    assert_eq!(rpc.calls(Method::GetTransaction), 0);
    assert_eq!(rpc.calls(Method::GetEpochInfo), 0);
}

/// Spec §1.6 step 7: the polls of a signature are registered from before
/// its send. A full notification that comes while the send's reply is
/// awaited (300 ms) is the first poll's: the order resolves when the reply
/// comes, with no status read and no `getTransaction`.
#[tokio::test(start_paused = true)]
async fn a_notification_before_the_send_s_reply_resolves_the_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.delay_sends(Duration::from_millis(300));
    let order = gtc("O-REST", spot, OrderSide::Buy);
    let ((client, mut rx, _cache, feed), signature) =
        hinted_and_sent(&rpc, pending_script(), &order).await;
    let t0 = tokio::time::Instant::now();
    assert!(feed.notify(&signature, TX_SLOT, resting_logs(VID, 0, PX_RAW)));
    tokio::time::sleep_until(t0 + Duration::from_millis(100)).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);
    let events = order_events(&mut rx, 1).await;
    let resolved_ms = t0.elapsed().as_millis();
    assert_eq!(shape(&events), [("Accepted", vid(VID))]);
    assert!(
        (295..=400).contains(&resolved_ms),
        "at the send's reply: {resolved_ms} ms"
    );
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(rpc.status_calls(&signature), 0);
    assert_eq!(rpc.calls(Method::GetTransaction), 0);
}

/// Spec §1.6 step 7, Invariant 4, §1.9 Apply: a notification with an error
/// is the outcome of the poll it starts, and its error the reason. Here the
/// notification says venue error 131, a status read would say 132, and
/// `getTransaction` 133: the order is rejected with 131, with no read of the
/// transaction and no status read after the one the poll made before it.
#[tokio::test(start_paused = true)]
async fn a_notification_with_an_error_is_the_outcome_and_its_error_the_reason() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let status_err = Some(instruction_error(2, 132));
    let mut script = SendScript::confirmed_err(TX_SLOT, Vec::new(), status_err.clone());
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, status_err))]);
    let read_err = Some(instruction_error(2, 133));
    script.transaction = Seq::of([Some((TX_SLOT, read_err, Vec::new(), Some(1)))]);
    let order = ioc_buy("O-WAKE", spot, qty());
    let ((_client, mut rx, _cache, feed), signature) =
        hinted_with_a_poll(&rpc, script, &order).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(feed.send(deriverse_nt::rpc::ws::LogsNotification {
        slot: Some(905),
        signature: signature.clone(),
        err: Some(instruction_error(2, 131)),
        logs: Vec::new(),
    }));
    ready_tasks_run().await;
    assert_eq!(reads_of(&rpc, &signature), 0, "no read of the transaction");
    assert_eq!(rpc.status_calls(&signature), 1, "and no status read");
    assert_eq!(
        rejected_reason(&drained_orders(&mut rx), order.client_order_id()),
        format!(r#"{DERIVERSE_PROGRAM_ERROR}: {{"InstructionError":[2,{{"Custom":131}}]}}"#)
    );
}

/// Spec §1.6 step 7, §1.9 Submit and Cancel: a failed transaction of ours,
/// notified in the first pause after its send, gives the reason a status
/// read of it gives today, from the notification's error alone: an IOC
/// with venue error 133 and no lines is rejected; one with 210 (no trade)
/// and a cut log is canceled with no venue order id; a cancel with 175 and
/// no lines is rejected as not resting, the entry staying. None is read.
#[tokio::test(start_paused = true)]
async fn a_failed_transaction_s_notification_gives_today_s_reason_with_no_read() {
    let spot = spot_id().await;
    let failed =
        |signature: &str, code: u32, logs: Vec<String>| deriverse_nt::rpc::ws::LogsNotification {
            slot: Some(TX_SLOT),
            signature: signature.to_string(),
            err: Some(instruction_error(2, code)),
            logs,
        };

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-133", spot, qty());
    let ((client, mut rx, _cache, feed), signature) =
        hinted_and_sent(&rpc, pending_script(), &order).await;
    assert!(feed.send(failed(&signature, 133, Vec::new())));
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(
        rejected_reason(&drained_orders(&mut rx), order.client_order_id()),
        format!(r#"{DERIVERSE_PROGRAM_ERROR}: {{"InstructionError":[2,{{"Custom":133}}]}}"#)
    );
    assert_eq!(
        (rpc.status_calls(&signature), reads_of(&rpc, &signature)),
        (0, 0)
    );
    assert_eq!(client.in_flight(), 0);

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-210", spot, qty());
    let ((client, mut rx, _cache, feed), signature) =
        hinted_and_sent(&rpc, pending_script(), &order).await;
    let lines = no_trade_ioc_fixture()["error"]["data"]["logs"]
        .as_array()
        .expect("logs")
        .iter()
        .map(|l| l.as_str().expect("log line").to_string())
        .collect();
    assert!(feed.send(failed(&signature, 210, cut(lines))));
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_canceled_without_venue_id(&drained_orders(&mut rx), order.client_order_id());
    assert_eq!(
        (rpc.status_calls(&signature), reads_of(&rpc, &signature)),
        (0, 0)
    );
    assert_eq!(client.in_flight(), 0);

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    rpc.set_send_scripts(vec![pending_script()]);
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    eventually(|| rpc.sent().len() == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    assert!(feed.send(failed(&signature, 175, Vec::new())));
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    let (reason, _) = cancel_rejected(&drained_orders(&mut rx), "O-REST", 700);
    assert_eq!(reason, DERIVERSE_NOT_RESTING);
    assert!(client.table().entries.contains_key(&(0, 700)), "it stays");
    assert_eq!(
        (rpc.status_calls(&signature), reads_of(&rpc, &signature)),
        (0, 0)
    );
}

/// Spec §1.6 step 7, §1.9 Hint, §2.1: a notification of ours with no slot
/// is never the outcome, full or failed: its poll reads the transaction
/// once, and the outcome is the reply's, at the reply's slot. A resting GTC
/// takes its `base` from that slot; a failed IOC is rejected with the
/// reply's error, not the notification's.
#[tokio::test(start_paused = true)]
async fn a_notification_of_ours_without_a_slot_is_read_and_the_reply_is_the_outcome() {
    let spot = spot_id().await;
    let slotless = |signature: &str, err: Option<serde_json::Value>, logs: Vec<String>| {
        deriverse_nt::rpc::ws::LogsNotification {
            slot: None,
            signature: signature.to_string(),
            err,
            logs,
        }
    };

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let logs = resting_logs(VID, 0, PX_RAW);
    let mut script = pending_script();
    let count = venue_invocations(&logs);
    script.transaction = Seq::of([Some((TX_SLOT, None, logs.clone(), count))]);
    let order = gtc("O-REST", spot, OrderSide::Buy);
    let ((client, mut rx, _cache, feed), signature) = hinted_and_sent(&rpc, script, &order).await;
    assert!(feed.send(slotless(&signature, None, logs)));
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    assert_eq!(
        client.table().base,
        BTreeMap::from([(0, (TX_SLOT - 1, 12))])
    );
    assert_eq!(
        (reads_of(&rpc, &signature), rpc.status_calls(&signature)),
        (1, 0)
    );

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut script = pending_script();
    let read_err = Some(instruction_error(2, 133));
    script.transaction = Seq::of([Some((TX_SLOT, read_err, Vec::new(), Some(1)))]);
    let order = ioc_buy("O-133", spot, qty());
    let ((client, mut rx, _cache, feed), signature) = hinted_and_sent(&rpc, script, &order).await;
    let notified_err = Some(instruction_error(2, 131));
    assert!(feed.send(slotless(&signature, notified_err, Vec::new())));
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(
        rejected_reason(&drained_orders(&mut rx), order.client_order_id()),
        format!(r#"{DERIVERSE_PROGRAM_ERROR}: {{"InstructionError":[2,{{"Custom":133}}]}}"#)
    );
    assert_eq!(
        (reads_of(&rpc, &signature), rpc.status_calls(&signature)),
        (1, 0)
    );
}

/// Spec §1.8, §1.9 Settle, with `ws_url` and `rpc_url` on two hosts and the
/// second a slot behind the first: a resting GTC of ours resolves from its
/// notification at `TX_SLOT`, `base = (TX_SLOT − 1, 12)`. The spec §1.8
/// read after the outcome is answered at `TX_SLOT − 1`: not emitted. The
/// first order-state read, at `TX_SLOT − 1` too, is not past that `base`:
/// dropped at its settle, one `warn`. The reads after them, past the slot,
/// settle, and the account read is emitted.
#[tokio::test(start_paused = true)]
async fn reads_from_a_node_behind_a_notified_outcome_are_not_emitted_nor_settled() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state(&rpc, &primary, 900, 0, &[]);
    let order = gtc("O-REST", spot, OrderSide::Buy);
    let ((client, mut rx, _cache, feed), signature) =
        hinted_and_sent(&rpc, pending_script(), &order).await;
    assert_eq!(client.last_read_slot(), 900);
    let resting = [(VID, 0, QTY_RAW, PX_RAW)];
    script_order_state(&rpc, &primary, TX_SLOT - 1, 13, &resting);
    let reads = rpc.account_state_calls().len();
    capture_logs();
    assert!(feed.notify(&signature, TX_SLOT, resting_logs(VID, 0, PX_RAW)));
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    assert_eq!(client.table().base[&0], (TX_SLOT - 1, 12));
    assert!(rpc.account_state_calls().len() > reads, "read after it");
    assert_eq!(client.last_read_slot(), 900, "and not emitted");

    // 5 s: an order-state read at `TX_SLOT − 1`. 10 s: it is dropped at its
    // settle, and the next one is taken at `TX_SLOT`.
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    let behind: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Warn && msg.contains("order-state read"))
        .map(|(_, msg)| msg)
        .collect();
    assert_eq!(behind.len(), 1, "{behind:?}");
    let at = format!("at slot {}", TX_SLOT - 1);
    assert!(behind[0].contains(&at), "{}", behind[0]);
    assert_eq!(client.table().base[&0], (TX_SLOT - 1, 12));

    // The node has caught up. 15 s: the read at `TX_SLOT` settles.
    script_order_state(&rpc, &primary, TX_SLOT + 1, 13, &resting);
    tokio::time::sleep(PASS).await;
    assert_eq!(client.table().base[&0], (TX_SLOT, 13));
    client.query_account(query()).unwrap();
    eventually(|| client.task_count() == HINTED_TASKS).await;
    assert_eq!(client.last_read_slot(), TX_SLOT + 1);
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );
}

/// Spec §1.6 step 7, §1.9 Apply: a full notification of ours that comes
/// while its poll's status path is in flight (the status read said
/// `confirmed`; its `getTransaction`, 100 ms long, not answered yet) is no
/// outcome of that poll: the reply is, and the order's events come once.
/// The notification goes with the poll's registration, and the hint takes
/// no notification of a ledger entry's signature.
#[tokio::test(start_paused = true)]
async fn a_notification_while_its_poll_reads_the_transaction_gives_the_events_once() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    rpc.delay_transactions(Duration::from_millis(100));
    let logs = resting_logs(VID, 0, PX_RAW);
    let order = gtc("O-REST", spot, OrderSide::Buy);
    let ((client, mut rx, _cache, feed), signature) =
        hinted_and_sent(&rpc, SendScript::confirmed(TX_SLOT, logs.clone()), &order).await;
    eventually(|| reads_of(&rpc, &signature) == 1).await;
    assert_eq!(rpc.status_calls(&signature), 1);
    assert_eq!(rpc.calls(Method::GetTransaction), 0, "not answered yet");
    assert!(feed.notify(&signature, TX_SLOT, logs));
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [("Submitted", None), ("Accepted", vid(VID))]
    );
    assert_eq!(client.table().entries, the_resting_entry());
    assert_eq!(
        (
            rpc.status_calls(&signature),
            rpc.calls(Method::GetTransaction)
        ),
        (1, 1)
    );
    assert_eq!(client.poll_wakes().expect("connected").polls(), 0);
}

/// Spec §1.9 Hint, Apply, the take-off wait: one full notification of
/// another party's swap delivered twice while the first hand-over waits.
/// SECOND fills 0.04999999 and its revoke leaves 10 raw units where the
/// table would hold 0.01000001: its hand-over waits, and so does the
/// hand-over of its second notification. FIRST, notified meanwhile, is
/// applied. SECOND's first task applies it at its next hand-over; the
/// second task's next hand-over finds it applied. One `OrderFilled` of each
/// fill, then `OrderCanceled`; nothing is read.
#[tokio::test(start_paused = true)]
async fn a_full_notification_delivered_twice_during_its_take_off_wait_is_applied_once() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let first = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    let second = swap_logs_leaving(700, 0, 49_999_990, 56, 5_004, Some(10));
    capture_logs();
    assert!(feed.notify("SECOND", 906, second.clone()));
    eventually(|| client.task_count() == HINTED_TASKS + 1).await;
    tokio::time::sleep(A_LITTLE).await;
    assert!(feed.notify("SECOND", 906, second));
    eventually(|| client.task_count() == HINTED_TASKS + 2).await;
    assert!(drained_orders(&mut rx).is_empty(), "both wait");

    assert!(feed.notify("FIRST", 905, first));
    eventually(|| client.table().entries.is_empty() && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        shape(&orders),
        [
            ("Filled", vid(700)),
            ("Filled", vid(700)),
            ("Canceled", vid(700))
        ]
    );
    assert_eq!(
        fills_shown(&orders),
        [
            maker_usdc("0-5001-M", "0.010000000", PX, "-0.00005600 USDC"),
            maker_usdc("0-5005-M", "0.049999990", PX, "-0.00005600 USDC"),
        ]
    );
    let waits = take_off_waits();
    assert_eq!(waits.len(), 4, "{waits:?}");
    let found_applied: Vec<&String> = waits
        .iter()
        .filter(|w| w.contains("hand-over 2 of 3: not applied by it"))
        .collect();
    assert_eq!(found_applied.len(), 1, "{waits:?}");
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new());
}

/// Spec §1.9 Apply, the take-off wait: a cancel of ours and the fill it
/// raced, both notified full within one poll interval, in either order. The
/// fill first: the cancel's line then leaves what the table holds. The
/// cancel first: its line leaves less than the table holds, and its
/// hand-over waits; the fill is applied meanwhile, and the next hand-over
/// applies the cancel. Either way the maker `OrderFilled`, then
/// `OrderCanceled`, and never the entry's `CANCELED` report in their place;
/// no status read and no `getTransaction`.
#[tokio::test(start_paused = true)]
async fn a_cancel_and_the_fill_it_raced_notified_in_either_order_are_the_fill_then_the_cancel() {
    let spot = spot_id().await;
    let fill = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    let line = SpotOrderCancelReport {
        seq_no: 5_004,
        ..cancel_report(700, 50_000_000)
    };
    let canceled = program_data_lines(&[bytemuck::bytes_of(&line)]);
    for fill_first in [true, false] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
        rpc.set_send_scripts(vec![pending_script()]);
        client
            .cancel_order(cancel(spot, "O-REST", vid(700)))
            .unwrap();
        eventually(|| rpc.sent().len() == 1).await;
        let signature = tx_signature(&rpc.sent()[0]);
        let (a, b) = (
            ("FILL", 905, fill.clone()),
            (signature.as_str(), 907, canceled.clone()),
        );
        let (one, two) = if fill_first { (a, b) } else { (b, a) };
        capture_logs();
        assert!(feed.notify(one.0, one.1, one.2));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(feed.notify(two.0, two.1, two.2));
        eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(reports.is_empty(), "fill first {fill_first}: {reports:?}");
        assert_eq!(
            shape(&orders),
            [("Filled", vid(700)), ("Canceled", vid(700))],
            "fill first {fill_first}"
        );
        assert_eq!(
            fills_shown(&orders),
            [maker_usdc(
                "0-5001-M",
                "0.010000000",
                PX,
                "-0.00005600 USDC"
            )],
            "fill first {fill_first}"
        );
        assert!(client.table().entries.is_empty(), "fill first {fill_first}");
        let waits = take_off_waits();
        let held = if fill_first { 0 } else { 2 };
        assert_eq!(waits.len(), held, "fill first {fill_first}: {waits:?}");
        assert_eq!(
            (rpc.status_calls(&signature), rpc.transaction_calls().len()),
            (0, 0),
            "fill first {fill_first}"
        );
    }
}

/// A connected client that takes hints, with an empty table, and the list
/// `orders` submitted as one mass replace, sent as send 0 and answered by
/// `script`: the client, and the signature, once it is sent.
async fn hinted_with_a_mass_replace_sent(
    rpc: &Arc<ScriptedRpc>,
    script: SendScript,
    orders: &[OrderAny],
) -> (Hinted, String) {
    rpc.set_send_scripts(vec![script]);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit_list(&client, &cache, orders, mass_params());
    eventually(|| rpc.sent().len() == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    ((client, rx, cache, feed), signature)
}

/// Spec §1.5, §1.6 step 7, §1.9 Hint: a notification of ours whose log is
/// cut, here after the venue's invocation closed, is read: the reply's
/// count of venue instructions decides whether the mass replace is whole.
/// Counted 1, it is: each order accepted and resting, the ledger entry
/// terminal. Counted 2, it is not: each order accepted, no entry, one
/// error naming the cut, the ledger entry retained. One read, no status
/// read.
#[tokio::test(start_paused = true)]
async fn a_cut_notification_of_ours_is_read_and_whole_or_not_by_the_count() {
    let spot = spot_id().await;
    let lines = cut(mass_replace_lines(65, 0, &[], &ladder_placed(), 30));
    for n in [1, 2] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let mut script = pending_script();
        script.transaction = Seq::of([Some((TX_SLOT, None, lines.clone(), Some(n)))]);
        let list = bids_first_ladder("L", spot);
        let ((client, mut rx, _cache, feed), signature) =
            hinted_with_a_mass_replace_sent(&rpc, script, &list).await;
        capture_logs();
        assert!(feed.notify(&signature, TX_SLOT, lines.clone()));
        eventually(|| client.task_count() == HINTED_TASKS).await;
        let events = drained_orders(&mut rx);
        assert_eq!(
            named_at(&events[4..]),
            [
                ("Accepted", vid(801), "L-B1".to_string()),
                ("Accepted", vid(802), "L-B2".to_string()),
                ("Accepted", vid(803), "L-A1".to_string()),
                ("Accepted", vid(804), "L-A2".to_string()),
            ],
            "counted {n}"
        );
        let errors = errors_holding(&signature);
        if n == 1 {
            assert_eq!(client.table().entries, ladder_entries());
            assert_eq!(client.in_flight(), 0, "terminal");
            assert_eq!(errors, Vec::<String>::new());
        } else {
            assert!(client.table().entries.is_empty(), "no entry");
            assert_eq!(client.in_flight(), 1, "retained");
            assert_eq!(errors.len(), 1, "{errors:?}");
            assert!(errors[0].contains("truncated"), "{errors:?}");
        }
        assert_eq!(reads_of(&rpc, &signature), 1, "counted {n}");
        assert_eq!(rpc.status_calls(&signature), 0, "counted {n}");
    }
}

/// `raw` (9 decimals) as a price.
fn price_of(raw: i64) -> Price {
    Price::from(format!("{}.{:09}", raw / 1_000_000_000, raw % 1_000_000_000).as_str())
}

/// Bid `k` (0 to 15) of the 32-order ladder: 54.555 less 0.01 per rank.
fn bid_32(k: i64) -> i64 {
    54_555_000_000 - 10_000_000 * k
}

/// Ask `k` (0 to 15) of the 32-order ladder: 55.665 plus 0.01 per rank.
fn ask_32(k: i64) -> i64 {
    55_665_000_000 + 10_000_000 * k
}

/// Sixteen bids `{prefix}-B1` to `{prefix}-B16`, then sixteen asks
/// `{prefix}-A1` to `{prefix}-A16`, each a post-only GTC of 0.02.
fn ladder_32(prefix: &str, spot: InstrumentId) -> Vec<OrderAny> {
    let order = |id: String, side, raw| {
        let qty = Quantity::from("0.020000000");
        let post_only = Flags {
            post_only: true,
            ..NO_FLAGS
        };
        limit_at(
            &id,
            spot,
            side,
            qty,
            price_of(raw),
            TimeInForce::Gtc,
            post_only,
        )
    };
    let bids = (0..16).map(|k| order(format!("{prefix}-B{}", k + 1), OrderSide::Buy, bid_32(k)));
    let asks = (0..16).map(|k| order(format!("{prefix}-A{}", k + 1), OrderSide::Sell, ask_32(k)));
    bids.chain(asks).collect()
}

/// The venue's place of [`ladder_32`], in its log order: 801 to 816 the
/// bids, 817 to 832 the asks, each resting whole.
fn placed_32() -> Vec<(i64, u8, i64, i64)> {
    let bids = (0..16).map(|k| (801 + k, 0, LADDER_QTY_RAW, bid_32(k)));
    let asks = (0..16).map(|k| (817 + k, 1, LADDER_QTY_RAW, ask_32(k)));
    bids.chain(asks).collect()
}

/// Spec §1.6 step 7, §1.9 Mass replace, Apply: a mass replace of 32 orders
/// resolves from its full notification as from its reads. Run A: confirmed
/// at the first poll, its transaction read. Run B: its lines notified in
/// the first pause. Both: 32 `OrderSubmitted`, then 32 `OrderAccepted` in
/// the venue's order, each under the venue order its group names, the
/// table the 32 resting whole, the ledger entry terminal; B with no status
/// read and no `getTransaction`.
#[tokio::test(start_paused = true)]
async fn a_mass_replace_of_32_resolves_from_its_notification_as_from_its_reads() {
    let spot = spot_id().await;
    let lines = mass_replace_lines(65, 0, &[], &placed_32(), 30);
    let ids: Vec<String> = (1..=16)
        .map(|k| format!("L-B{k}"))
        .chain((1..=16).map(|k| format!("L-A{k}")))
        .collect();
    let mut runs = Vec::new();
    for notified in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let script = if notified {
            pending_script()
        } else {
            SendScript::confirmed(TX_SLOT, lines.clone())
        };
        let ((client, mut rx, _cache, feed), signature) =
            hinted_with_a_mass_replace_sent(&rpc, script, &ladder_32("L", spot)).await;
        if notified {
            assert!(feed.notify(&signature, TX_SLOT, lines.clone()));
        }
        eventually(|| client.task_count() == HINTED_TASKS).await;
        let events = drained_orders(&mut rx);
        let submitted: Vec<_> = ids
            .iter()
            .map(|id| ("Submitted", None, id.clone()))
            .collect();
        let accepted: Vec<_> = (801..=832)
            .zip(&ids)
            .map(|(order_id, id)| ("Accepted", vid(order_id), id.clone()))
            .collect();
        assert_eq!(named_at(&events[..32]), submitted, "notified {notified}");
        assert_eq!(named_at(&events[32..]), accepted, "notified {notified}");
        let entries: BTreeMap<(u32, i64), Entry> = placed_32()
            .into_iter()
            .map(|(id, side, qty, px)| ((0, id), entry(side, px, qty, qty)))
            .collect();
        let table = client.table();
        assert_eq!(table.entries, entries, "notified {notified}");
        assert_eq!(client.in_flight(), 0, "notified {notified}: terminal");
        if notified {
            assert_eq!(rpc.status_calls(&signature), 0);
            assert_eq!(rpc.calls(Method::GetTransaction), 0);
        }
        runs.push((shape(&events), table));
    }
    assert_eq!(runs[0], runs[1], "the same events and table");
}

/// Spec §1.9 Hint: a full notification whose signature has no running poll
/// and that the hint does not take reads nothing, gives no event, changes
/// no table and registers nothing. Here: the transaction of an IOC SELL of
/// ours once resolved (its poll over, its transaction applied), whose lines
/// hold a fill of our resting bid 700 (an own order matched against an own
/// entry), notified with those lines; and a transaction the client never
/// sent whose lines name no order of ours. One never sent whose lines name
/// ours is any hinted transaction (`a_maker_fill_is_one_order_filled_by_its_hint`).
#[tokio::test(start_paused = true)]
async fn a_notification_of_a_signature_with_no_running_poll_reads_nothing() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let place = SpotPlaceOrderReport {
        side: 1,
        order_id: 702,
        seq_no: 5_001,
        ..place_report(20_000_000)
    };
    let fill = SpotFillOrderReport {
        side: 0,
        client_id: ClientId(65),
        order_id: 700,
        ..fill_report(20_000_000, 5_002)
    };
    let fees = SpotFeesReport {
        seq_no: 5_003,
        ..fees_report(300)
    };
    let landed = program_data_lines(&[
        bytemuck::bytes_of(&place),
        bytemuck::bytes_of(&fill),
        bytemuck::bytes_of(&fees),
    ]);
    rpc.set_send_scripts(vec![SendScript::confirmed(TX_SLOT, landed.clone())]);
    let qty = Quantity::from("0.020000000");
    let order = limit(
        "O-SELF",
        spot,
        OrderSide::Sell,
        qty,
        TimeInForce::Ioc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    eventually(|| rpc.sent().len() == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [
            ("Submitted", None),
            ("Accepted", vid(702)),
            ("Filled", vid(702)),
            ("Filled", vid(700))
        ]
    );
    let wakes = client.poll_wakes().expect("connected");
    assert_eq!(wakes.polls(), 0, "its poll is over");
    let table = client.table();
    assert_eq!(table.entries[&(0, 700)].remaining, 40_000_000);
    let calls = rpc.total_calls();

    assert!(feed.notify(&signature, TX_SLOT, landed));
    let theirs = program_data_lines(&[bytemuck::bytes_of(&fill_report(10_000_000, 5_010))]);
    assert!(feed.notify("NEVER-SENT", TX_SLOT + 1, theirs));
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert_eq!(rpc.total_calls(), calls, "no read");
    assert!(drain(&mut rx).is_empty(), "no event");
    assert_eq!(client.table(), table, "no change of the table");
    assert_eq!(wakes.polls(), 0, "nothing registered");
}

/// Spec Invariant 4, §1.9 Apply: the poll's outcome from a full
/// notification is the one from the reads. Two submits, each unseen at its
/// first status read and confirmed at the next: the crossing IOC of
/// `crossing_ioc_fixture_fills_by_position` and the resting GTC of
/// `a_gtc_limit_order_rests_accepted_with_an_entry_and_no_terminal_event`,
/// whose entry and `base` hold its slot. Each gives the same events and the
/// same table whether its outcome came from its notification (its slot and
/// lines, with no read of the transaction) or after the pause (the status
/// read and its `getTransaction`).
#[tokio::test(start_paused = true)]
async fn the_events_from_a_notification_are_those_from_the_reads() {
    let spot = spot_id().await;
    let orders = [
        (
            ioc_buy("O-CROSS", spot, Quantity::from("0.064514173")),
            fixture_logs("tx_2m7vZAmp"),
        ),
        (
            gtc("O-REST", spot, OrderSide::Buy),
            resting_logs(VID, 0, PX_RAW),
        ),
    ];
    let mut runs = Vec::new();
    for (order, logs) in &orders {
        for notified in [false, true] {
            let rpc = Arc::new(ScriptedRpc::mainnet());
            let mut script = SendScript::confirmed(TX_SLOT, logs.clone());
            script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
            let ((client, mut rx, _cache, feed), signature) =
                hinted_with_a_poll(&rpc, script, order).await;
            let t0 = tokio::time::Instant::now();
            if notified {
                tokio::time::sleep(Duration::from_millis(100)).await;
                assert!(feed.notify(&signature, TX_SLOT, logs.clone()));
            }
            eventually(|| client.task_count() == HINTED_TASKS).await;
            let resolved_ms = t0.elapsed().as_millis();
            let events = drained_orders(&mut rx);
            runs.push((
                shape(&events),
                fills_shown(&events),
                client.table(),
                client.in_flight(),
            ));
            if notified {
                assert!(resolved_ms < 200, "by the notification: {resolved_ms} ms");
                assert_eq!(reads_of(&rpc, &signature), 0, "no read of it");
                assert_eq!(rpc.status_calls(&signature), 1, "the poll's first only");
            } else {
                assert!(resolved_ms >= 495, "after the pause: {resolved_ms} ms");
            }
        }
    }
    let v = vid(17_782_742);
    assert_eq!(
        runs[0].0,
        [
            ("Submitted", None),
            ("Accepted", v),
            ("Filled", v),
            ("Filled", v)
        ]
    );
    assert_eq!(
        runs[0].1,
        [
            taker_usdc(
                "0-54698712",
                "0.060904329",
                "76.720000000",
                "0.00000000 USDC"
            ),
            taker_usdc(
                "0-54698713",
                "0.003609844",
                "76.717442637",
                "0.00024600 USDC"
            ),
        ]
    );
    assert_eq!(runs[0].3, 0, "terminal");
    assert_eq!(runs[0], runs[1], "the crossing IOC");
    assert_eq!(runs[2].0, [("Submitted", None), ("Accepted", vid(VID))]);
    assert_eq!(runs[2].2.entries, the_resting_entry());
    assert_eq!(runs[2].2.base, BTreeMap::from([(0, (TX_SLOT - 1, 12))]));
    assert_eq!(runs[2].3, 0, "terminal");
    assert_eq!(runs[2], runs[3], "the resting GTC");
}

/// Spec §1.6 step 7, Invariant 17: the poll `connect` restarts is woken as
/// the poll after a send is.
#[tokio::test(start_paused = true)]
async fn a_poll_restarted_at_connect_is_woken_by_a_notification() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-WAKE", spot, qty());
    let ((mut client, mut rx, _cache, feed), signature) =
        hinted_with_a_poll(&rpc, pending_script(), &order).await;
    client.disconnect().await.unwrap();
    drain(&mut rx);
    client.connect().await.expect("reconnect");
    eventually(|| rpc.status_calls(&signature) == 2).await;
    let t0 = tokio::time::Instant::now();
    tokio::time::sleep_until(t0 + Duration::from_millis(100)).await;
    assert_eq!(rpc.status_calls(&signature), 2);
    assert_eq!(reads_of(&rpc, &signature), 0);
    assert!(feed.notify(&signature, 905, Vec::new()));
    ready_tasks_run().await;
    assert_eq!(reads_of(&rpc, &signature), 1, "at once");
    assert_eq!(rpc.calls(Method::SendTransaction), 1);
}

/// Spec §1.6 step 7: a poll is registered to be woken while it runs, and no
/// longer: not after its outcome (confirmed, expired), not for a send
/// rejected before any poll, and not after the teardown aborts it.
#[tokio::test(start_paused = true)]
async fn a_poll_is_registered_while_it_runs_and_no_longer() {
    let spot = spot_id().await;
    let placed = program_data_lines(&[bytemuck::bytes_of(&place_report(100_000_000))]);
    let rejected = SendError::Definitive {
        reason: "insufficient funds for fee".to_string(),
        err: None,
    };
    let accepted_canceled = [("Accepted", vid(VID)), ("Canceled", vid(VID))];
    let canceled = [("Canceled", None)];
    let rejected_event = [("Rejected", None)];
    let ended = [
        (
            SendScript::confirmed(TX_SLOT, placed),
            None,
            &accepted_canceled[..],
        ),
        (SendScript::expires(), None, &canceled[..]),
        (SendScript::default(), Some(rejected), &rejected_event[..]),
    ];
    for (script, send, events) in ended {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        rpc.set_send_scripts(vec![script]);
        if let Some(e) = send {
            rpc.push_send(Err(e));
        }
        let (mut client, mut rx, cache, _feed) = test_client_hinted(rpc.clone());
        client.connect().await.expect("connect");
        drain(&mut rx);
        submit(&client, &cache, &ioc_buy("O-ENDS", spot, qty()));
        eventually(|| client.task_count() == HINTED_TASKS).await;
        let shown = shape(&drained_orders(&mut rx));
        assert_eq!(shown[0], ("Submitted", None));
        assert_eq!(&shown[1..], events);
        let wakes = client.poll_wakes().expect("connected");
        assert_eq!(wakes.polls(), 0, "after {events:?}");
    }

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-WAKE", spot, qty());
    let ((mut client, _rx, _cache, _feed), _signature) =
        hinted_with_a_poll(&rpc, pending_script(), &order).await;
    let wakes = client.poll_wakes().expect("connected");
    assert_eq!(wakes.polls(), 1, "while it runs");
    client.disconnect().await.unwrap();
    eventually(|| wakes.polls() == 0).await;
    assert_eq!(client.in_flight(), 1, "the entry is retained");
}

/// The info records this thread logged that hold `tag`.
fn infos_tagged(tag: &str) -> Vec<String> {
    captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Info && msg.contains(tag))
        .map(|(_, msg)| msg)
        .collect()
}

/// The poll's notified read and the hint's reads log no `info` line of
/// their own: a poll's notified read of a cut notification that finds
/// nothing, and one that finds the transaction at its second read; a hint
/// read at its fifth read, and one never read, which leaves one `warn`.
#[tokio::test(start_paused = true)]
async fn no_wake_or_hint_read_line_is_logged() {
    let spot = spot_id().await;
    capture_logs();
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let order = ioc_buy("O-WAKE", spot, qty());
    let ((_client, _rx, _cache, feed), signature) =
        hinted_with_a_poll(&rpc, pending_script(), &order).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(feed.notify(&signature, 905, cut(Vec::new())));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(reads_of(&rpc, &signature), 4, "not read in 4 attempts");

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut script = pending_script();
    script.transaction = Seq::of([None, Some((TX_SLOT, None, Vec::new(), Some(0)))]);
    let order = ioc_buy("O-READ", spot, qty());
    let ((_client, _rx, _cache, feed), found) = hinted_with_a_poll(&rpc, script, &order).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(feed.notify(&found, 906, cut(Vec::new())));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(reads_of(&rpc, &found), 2, "read at attempt 2 of 4");

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (_client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let lines = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    let read = (905, None, lines.clone(), venue_invocations(&lines));
    // Read at the first read after the notified read.
    rpc.set_transaction("SWAP", Seq::of([None, None, None, None, Some(read)]));
    rpc.set_transaction("LOST", Seq::of([None]));
    assert!(feed.notify("SWAP", 905, cut(lines.clone())));
    assert!(feed.notify("LOST", 906, cut(lines)));
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Filled", vid(700))]);
    assert_eq!((reads_of(&rpc, "SWAP"), reads_of(&rpc, "LOST")), (5, 6));

    assert_eq!(infos_tagged("[log:wake]"), Vec::<String>::new());
    assert_eq!(infos_tagged("[log:hint-read]"), Vec::<String>::new());
    let warned: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Warn && msg.contains("LOST"))
        .map(|(_, msg)| msg)
        .collect();
    assert_eq!(
        warned,
        ["deriverse: hinted tx LOST not read in 6 attempts: left to the scan"]
    );
}

// ── Client: logs the runtime cut (spec §1.5, §1.9 Apply) ──

/// The router of mainnet transaction `2vEEPXtx…` (slot 479 556 617), and its
/// next leg after the venue's.
const ROUTER: &str = "proVF4pMXVaYqmy4NjniPh4pqKNfMmsihgd4wdkCX3u";
const NEXT_LEG: &str = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA";

/// The router's invocation, `inner` inside it, then the runtime's cut.
fn routed(inner: &[String]) -> Vec<String> {
    let mut logs = vec![format!("Program {ROUTER} invoke [1]")];
    logs.extend_from_slice(inner);
    logs.push(LOG_TRUNCATED.to_string());
    logs
}

/// `frame`, a venue invocation of `program_data_lines`, at depth 2, its
/// first `lines` lines only when given.
fn venue_at_2(frame: &[String], lines: Option<usize>) -> Vec<String> {
    let mut v = frame[..lines.unwrap_or(frame.len())].to_vec();
    v[0] = format!("Program {PROGRAM_ID} invoke [2]");
    v
}

/// The router's next leg, which logs nothing of the venue.
fn next_leg() -> Vec<String> {
    vec![
        format!("Program {NEXT_LEG} invoke [2]"),
        "Program log: Instruction: Swap".to_string(),
    ]
}

/// A transaction of another party landed at `slot` with `logs`, its reply
/// counting `venue_instructions`.
fn landed_counted(rpc: &ScriptedRpc, signature: &str, slot: u64, logs: Vec<String>, n: u32) {
    rpc.set_transaction(signature, Seq::of([Some((slot, None, logs, Some(n)))]));
}

/// Spec §1.5, §1.9 Apply: a routed swap fills part of the entry and the
/// program removes what is left, below its minimum (tag 14); both lines
/// stand before the cut, after the venue's invocation closed. The
/// transaction is whole: one maker `OrderFilled`, then the entry's
/// `OrderCanceled`, and no error.
#[tokio::test]
async fn a_partial_fill_and_the_removal_of_its_remainder_before_the_cut_are_one_fill_then_the_cancel(
) {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    capture_logs();
    let frame = swap_logs_leaving(700, 0, 59_999_990, 56, 5_000, Some(10));
    let mut inner = venue_at_2(&frame, None);
    inner.extend(next_leg());
    let logs = routed(&inner);
    landed_counted(&rpc, "SWAP", 905, logs.clone(), 1);
    assert!(feed.notify("SWAP", 905, logs));

    let events = order_events(&mut rx, 2).await;
    assert_eq!(
        shape(&events),
        [("Filled", vid(700)), ("Canceled", vid(700))]
    );
    assert_eq!(
        fills_shown(&events[..1]),
        [maker_usdc(
            "0-5001-M",
            "0.059999990",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(errors_holding("SWAP"), Vec::<String>::new());
}

/// Spec §1.5, §1.9 Apply: the cut falls inside the venue's invocation,
/// after our fill's line. The transaction is not whole, and its lines
/// before the cut are read: the fill is the entry's maker `OrderFilled`,
/// and one `error` names the cut and the venue invocation that does not
/// close before it. The next read agrees with the table.
#[tokio::test(start_paused = true)]
async fn a_cut_inside_the_venue_s_invocation_after_our_fill_still_reports_the_fill() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    capture_logs();
    let frame = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    // The venue's invoke, the swap's head and our fill; then the cut.
    let logs = routed(&venue_at_2(&frame, Some(3)));
    landed_counted(&rpc, "SWAP", 905, logs.clone(), 1);
    page(&rpc, &[("SWAP", 905)]);
    script_order_state(&rpc, &primary, 910, 5_004, &[(700, 0, 50_000_000, PX_RAW)]);
    assert!(feed.notify("SWAP", 905, logs));

    let events = order_events(&mut rx, 1).await;
    assert_eq!(shape(&events), [("Filled", vid(700))]);
    assert_eq!(
        fills_shown(&events),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    let cut = errors_holding("tx SWAP");
    assert_eq!(cut.len(), 1, "{cut:?}");
    assert!(
        cut[0].contains("1 of 1 venue invocations do not close before the cut"),
        "{cut:?}"
    );

    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    assert_eq!(
        client.table().entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, 50_000_000)
    );
    assert_eq!(rpc.transaction_calls(), ["SWAP"]);
}

/// Spec §1.5, §1.9 Apply, Settle, Re-base: the reply counts one venue
/// instruction, and the venue's leg comes after the cut: no line of it is
/// read. One `error` names the cut; the next read holds no order and is
/// dropped, one `warn`; the read after it holds none either, and the
/// re-base drops the entry with no event and one `error` that names it.
#[tokio::test(start_paused = true)]
async fn a_venue_leg_after_the_cut_reads_nothing_and_the_re_base_drops_the_entry() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, _feed) = hinted_with_an_order_on_chain(&rpc).await;
    capture_logs();
    landed_counted(&rpc, "SWAP", 905, routed(&next_leg()), 1);
    page(&rpc, &[("SWAP", 905)]);
    script_order_state(&rpc, &primary, 910, 5_004, &[]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;

    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    let cut = errors_holding("tx SWAP");
    assert_eq!(cut.len(), 1, "{cut:?}");
    assert!(
        cut[0].contains("1 of 1 venue invocations do not close before the cut"),
        "{cut:?}"
    );
    assert!(
        client.table().entries.contains_key(&(0, 700)),
        "dropped read"
    );
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());

    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(errors_holding("tx SWAP").len(), 1, "applied once");
    let gone = errors_holding("0-700");
    assert_eq!(gone.len(), 1, "{gone:?}");
    assert!(gone[0].contains("rests no more"), "{gone:?}");
}

/// Spec §1.5, §1.9 Hint, Invariant 21: the runtime keeps lines after the
/// cut that fit, here a whole invocation of the venue program holding our
/// fill's line. That line is no report: the notification does not name
/// the signature, and when the scan reads the transaction its one line of
/// ours yields nothing. One `error` names the cut and the venue invocation
/// that does not close before it. That read is dropped, the entry still in
/// the table; the next read lacks the order too, and the entry goes.
#[tokio::test(start_paused = true)]
async fn a_line_of_ours_after_the_cut_is_never_read() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    capture_logs();
    let pool = program_data_lines(&[
        bytemuck::bytes_of(&PlaceSwapOrderReport {
            tag: log_type::SWAP_ORDER,
            instr_id: InstrId(0),
            seq_no: 5_000,
            ..Default::default()
        }),
        bytemuck::bytes_of(&fees_report(450)),
    ]);
    let ours = swap_logs(700, 0, 60_000_000, 56, 5_002, false);
    let mut logs = routed(&venue_at_2(&pool, None));
    logs.extend(venue_at_2(&ours, None));
    landed_counted(&rpc, "SWAP", 905, logs.clone(), 2);
    assert!(feed.notify("SWAP", 905, logs));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new(), "not hinted");

    page(&rpc, &[("SWAP", 905)]);
    script_order_state(&rpc, &primary, 910, 5_007, &[]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    assert_eq!(rpc.transaction_calls(), ["SWAP"], "read by the scan");
    let cut = errors_holding("tx SWAP");
    assert_eq!(cut.len(), 1, "{cut:?}");
    assert!(
        cut[0].contains("1 of 2 venue invocations do not close before the cut"),
        "{cut:?}"
    );
    assert!(
        client.table().entries.contains_key(&(0, 700)),
        "dropped read"
    );
    assert_eq!(drops_holding("0-700").len(), 1);

    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && events.is_empty(),
        "{reports:?} {events:?}"
    );
    assert_eq!(rpc.transaction_calls(), ["SWAP"], "read once");
    assert!(client.table().entries.is_empty());
}

// ── Client: the order-status reports (spec §2.4, Invariants 16, 19) ──

fn order_report(
    client_order_id: Option<&str>,
    venue_order_id: Option<VenueOrderId>,
) -> GenerateOrderStatusReport {
    GenerateOrderStatusReport::new(
        UUID4::new(),
        UnixNanos::default(),
        None,
        client_order_id.map(ClientOrderId::from),
        venue_order_id,
        None,
        None,
    )
}

/// A connected client whose table holds, from the read at `connect`, bid
/// 700 of the cached order `O-700` (0.1 at `PX`, 0.06 remaining) and ask
/// 701, of which the node knows nothing (0.04 at 77).
async fn with_two_orders_on_chain(
    rpc: &Arc<ScriptedRpc>,
) -> (
    DeriverseExecutionClient,
    UnboundedReceiver<ExecutionEvent>,
    Rc<RefCell<Cache>>,
) {
    let spot = spot_id().await;
    let resting = [
        (700, 0, 60_000_000, PX_RAW),
        (701, 1, 40_000_000, 77_000_000_000),
    ];
    script_order_state(rpc, &primary_address().await, 900, 5_000, &resting);
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    cache_open(&cache, &gtc("O-700", spot, OrderSide::Buy), 700);
    client.connect().await.expect("connect");
    drain(&mut rx);
    (client, rx, cache)
}

/// Spec §2.4: `generate_order_status_reports` is one report per entry of
/// the command's instrument, else per entry, from the table and with no RPC
/// call: orders that rested before `connect` are reported after it. The
/// single report is the entry's that the venue order id names, else the
/// cached order's of the client order id, else none. The mass status holds
/// the same reports.
#[tokio::test]
async fn the_order_status_reports_state_the_table_and_read_nothing() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, _rx, _cache) = with_two_orders_on_chain(&rpc).await;
    let calls = rpc.total_calls();
    let bid = (
        "0-700".to_string(),
        Some("O-700".to_string()),
        OrderStatus::PartiallyFilled,
        "0.100000000".to_string(),
        "0.040000000".to_string(),
    );
    let ask = (
        "0-701".to_string(),
        None,
        OrderStatus::Accepted,
        "0.040000000".to_string(),
        "0.000000000".to_string(),
    );
    for instrument in [None, Some(spot)] {
        let reports = client
            .generate_order_status_reports(&order_reports(instrument))
            .await
            .expect("reports");
        let shown: Vec<_> = reports.iter().map(report_shown).collect();
        assert_eq!(shown, [bid.clone(), ask.clone()]);
        assert_eq!(
            (
                reports[1].order_side,
                reports[1].price,
                reports[1].instrument_id
            ),
            (
                Some(OrderSide::Sell),
                Some(Price::from("77.000000000")),
                spot
            )
        );
    }
    // An instrument with no entry: none, and no error.
    assert!(client
        .generate_order_status_reports(&order_reports(Some(perp_id())))
        .await
        .expect("no entry")
        .is_empty());

    let single = |cmd: GenerateOrderStatusReport| {
        let client = &client;
        async move {
            let report = client.generate_order_status_report(&cmd).await;
            report.expect("single").as_ref().map(report_shown)
        }
    };
    assert_eq!(single(order_report(None, vid(701))).await, Some(ask));
    assert_eq!(
        single(order_report(Some("O-700"), None)).await,
        Some(bid.clone())
    );
    // The venue order id comes first.
    assert_eq!(
        single(order_report(Some("O-NONE"), vid(700))).await,
        Some(bid)
    );
    assert_eq!(single(order_report(Some("O-NONE"), None)).await, None);
    assert_eq!(single(order_report(None, vid(999))).await, None);
    assert_eq!(single(order_report(None, None)).await, None);

    let mass = client
        .generate_mass_status(None)
        .await
        .expect("mass status")
        .expect("Some");
    assert_eq!(
        (mass.order_reports().len(), mass.fill_reports().len()),
        (2, 0)
    );
    assert_eq!(rpc.total_calls(), calls, "no RPC");
}

/// Spec Invariant 16: `generate_order_status_report(s)` is `Err` while the
/// client is not connected, never an empty answer: before the first
/// `connect`, and after a `disconnect` that kept a table.
#[tokio::test]
async fn the_order_status_reports_are_err_while_not_connected() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting = [(700, 0, 60_000_000, PX_RAW)];
    script_order_state(&rpc, &primary_address().await, 900, 5_000, &resting);
    let (mut client, _rx, _cache) = test_client(rpc.clone());
    for connected_before in [false, true] {
        if connected_before {
            client.connect().await.expect("connect");
            client
                .generate_order_status_reports(&order_reports(None))
                .await
                .expect("connected");
            client.disconnect().await.unwrap();
            assert_eq!(client.table().entries.len(), 1, "the table is kept");
        }
        let calls = rpc.total_calls();
        let bulk = client
            .generate_order_status_reports(&order_reports(None))
            .await
            .expect_err("bulk");
        assert!(bulk.to_string().contains("not connected"), "{bulk:#}");
        client
            .generate_order_status_report(&order_report(None, vid(700)))
            .await
            .expect_err("single");
        assert!(client.generate_mass_status(None).await.is_err());
        assert_eq!(rpc.total_calls(), calls, "no RPC");
    }
}

/// Spec Invariant 19: a report states the table, never the chain ahead of
/// it. A fill has landed and the order-state read has seen it; until its
/// transaction is applied, and its `OrderFilled` emitted, the report holds
/// what the table holds. After, it holds the fill.
#[tokio::test(start_paused = true)]
async fn a_report_never_runs_ahead_of_the_events() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let filled = |client: &DeriverseExecutionClient| {
        let cmd = order_reports(None);
        let reports =
            futures_util::FutureExt::now_or_never(client.generate_order_status_reports(&cmd))
                .expect("no await point")
                .expect("reports");
        reports[0].filled_qty.to_string()
    };
    assert_eq!(filled(&client), "0.040000000");
    landed(
        &rpc,
        "SWAP",
        905,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    page(&rpc, &[("SWAP", 905)]);
    script_order_state(&rpc, &primary, 910, 5_003, &[(700, 0, 50_000_000, PX_RAW)]);

    // The read has the fill; the table has not.
    tokio::time::sleep(PASS + A_LITTLE).await;
    assert!(drained_orders(&mut rx).is_empty());
    assert_eq!(filled(&client), "0.040000000", "not ahead of the event");

    tokio::time::sleep(PASS).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Filled", vid(700))]);
    assert_eq!(filled(&client), "0.050000000");
}

// ── Client: a cancel targets every entry (spec §1.9 Cancel, Table) ──

/// Spec §1.9 Cancel: `cancel_all_orders` targets the entries of the
/// command's instrument, of its side when it names one, whether or not an
/// entry has a known order. With a side it is one `SpotOrderCancel` per
/// entry: here the one ask, 701, an order the node knows nothing of. Its
/// tag-13 line takes the entry off, and the entry's `CANCELED` report is
/// sent in the event's place.
#[tokio::test]
async fn cancel_all_with_a_side_cancels_an_entry_with_no_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_two_orders_on_chain(&rpc).await;
    let line = SpotOrderCancelReport {
        side: 1,
        ..cancel_report(701, 40_000_000)
    };
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        program_data_lines(&[bytemuck::bytes_of(&line)]),
    )]);
    client
        .cancel_all_orders(cancel_all(spot, Some(OrderSide::Sell)))
        .unwrap();
    eventually(|| client.task_count() == IDLE_TASKS && rpc.sent().len() == 1).await;

    let data: SpotOrderCancelData = bytemuck::pod_read_unaligned(&sent_venue_data(&rpc, 0));
    assert_eq!(
        (data.tag, data.side, data.instr_id.0, data.order_id),
        (13, 1, 0, 701)
    );
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-701".to_string(),
            None,
            OrderStatus::Canceled,
            "0.040000000".to_string(),
            "0.000000000".to_string()
        )
    );
    assert_eq!(
        client.table().entries.keys().collect::<Vec<_>>(),
        [&(0, 700)]
    );
}

/// Spec §1.9 Cancel and Table: with no side, one mass cancel whose rows are
/// read per targeted entry. An entry with no order is a target like any
/// other: when the transaction holds no line for it, its
/// `OrderCancelRejected` has no order to name, is not emitted, and is one
/// `error`. An instrument whose only entry has no order is mass-cancelled
/// all the same.
#[tokio::test]
async fn a_mass_cancel_targets_an_entry_with_no_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_two_orders_on_chain(&rpc).await;
    // The mass cancel's logs name 700 alone.
    rpc.set_send_scripts(vec![
        SendScript::confirmed(TX_SLOT, mass_cancel_logs(&[(700, 60_000_000)])),
        SendScript::confirmed(TX_SLOT + 1, mass_cancel_logs(&[(701, 40_000_000)])),
    ]);
    // A blockhash per transaction: two mass cancels of one instrument are
    // one transaction otherwise.
    let later = bs58::encode([0x5b_u8; 32]).into_string();
    rpc.set_blockhashes(Seq::of([
        (blockhash(), BLOCKHASH_LVBH),
        (later, BLOCKHASH_LVBH),
    ]));
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| client.task_count() == IDLE_TASKS && rpc.sent().len() == 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert_eq!(shape(&orders), [("Canceled", vid(700))]);
    assert!(reports.is_empty(), "{reports:?}");
    let errors = errors_holding("0-701");
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("no cancel report"), "{}", errors[0]);
    assert_eq!(
        client.table().entries.keys().collect::<Vec<_>>(),
        [&(0, 701)]
    );

    // The entry with no order is the only one left: a second mass cancel.
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| client.task_count() == IDLE_TASKS && rpc.sent().len() == 2).await;
    let data: SpotMassCancelData = bytemuck::pod_read_unaligned(&sent_venue_data(&rpc, 1));
    assert_eq!((data.tag, data.instr_id.0), (15, 0));
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id, vid(701).unwrap());
    assert_eq!(reports[0].order_status, OrderStatus::Canceled);
    assert!(client.table().entries.is_empty());
}

// ── Client: more of the fill path (spec §1.9) ──

/// Spec §1.9 Apply, Settle and Scan: the table here came from a submit, on
/// a wallet that had no orders row at `connect`, so `connect` read no order
/// state. The entry gives the instrument `base = (TX_SLOT − 1, 12)`, the
/// slot before the submit's and its `N`'s `seq_no`. Another party's swap
/// fills 0.04 of it; the first read that differs from the table is settled
/// after the scan of `(TX_SLOT − 1, s]`, which applies the swap: the order's
/// one maker `OrderFilled`, and no report.
#[tokio::test(start_paused = true)]
async fn an_entry_a_submit_makes_on_an_instrument_with_no_base_is_scanned_from_that_submit() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // At connect: the wallet's USDC, and no orders row.
    let usdc = token_row(USDC_TOKEN_ID, 12_340_000);
    rpc.set_account(&primary, &[900], client_primary_bytes(&[usdc]));
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![]).await;
    assert_eq!(client.table().base, the_resting_entry_gone().base);
    page(&rpc, &[("SWAP", TX_SLOT + 2)]);
    landed(
        &rpc,
        "SWAP",
        TX_SLOT + 2,
        swap_logs(VID, 0, 40_000_000, 56, 5_000, false),
    );
    let left = [(VID, 0, 60_000_000, PX_RAW)];
    script_order_state(&rpc, &primary, TX_SLOT + 5, 5_004, &left);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;

    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        fills_shown(&orders),
        [maker_usdc(
            "0-5001-M",
            "0.040000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    let table = client.table();
    assert_eq!(table.entries[&(0, VID)].remaining, 60_000_000);
    assert_eq!(table.base[&0], (TX_SLOT + 5, 5_004));
}

/// Spec Invariant 20, §1.9 Settle: a `connect` with a table settles it
/// like any read. The read taken at `connect` is settled at the first pass
/// after it. It lacks the entry that left while the client was away and
/// holds an order that came: it is dropped whole, one `warn`, so neither
/// the entry goes nor the order is taken. The read after it shows the same:
/// the entry goes, with one error, and the order becomes an entry and is
/// reported. That re-base unmarks the instrument: the read after it, which
/// lacks the new entry, is dropped in turn, not acted on.
#[tokio::test(start_paused = true)]
async fn a_connect_with_a_table_settles_it_at_the_next_pass() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    client.disconnect().await.unwrap();
    script_order_state(&rpc, &primary, 950, 5_100, &[(705, 1, QTY_RAW, PX_RAW)]);
    client.connect().await.expect("reconnect");
    assert_eq!(
        client.table().entries.keys().collect::<Vec<_>>(),
        [&(0, 700)]
    );
    drain(&mut rx);
    capture_logs();
    tokio::time::sleep(PASS + A_LITTLE).await;

    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    let table = client.table();
    assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&(0, 700)]);
    assert_eq!(table.base[&0], (900, 5_000));
    assert_eq!(drops_holding("0-700").len(), 1);
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());
    // The read after the next one holds no order.
    script_order_state_row_kept(&rpc, &primary, 952, 5_100, &[]);

    tokio::time::sleep(PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(reports[0].venue_order_id, vid(705).unwrap());
    let table = client.table();
    assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&(0, 705)]);
    assert_eq!(table.base[&0], (951, 5_100));
    assert_eq!(errors_holding("0-700").len(), 1);

    // The read that lacks the new entry is dropped, not acted on.
    tokio::time::sleep(PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    let table = client.table();
    assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&(0, 705)]);
    assert_eq!(table.base[&0], (951, 5_100));
    assert_eq!(drops_holding("0-705").len(), 1);
    assert_eq!(errors_holding("0-705"), Vec::<String>::new());
}

/// The calls a client makes in one minute, by method, from `since`.
fn calls_since(rpc: &ScriptedRpc, since: &[(Method, u64)]) -> Vec<(Method, u64)> {
    since
        .iter()
        .map(|(method, before)| (*method, rpc.calls(*method) - before))
        .collect()
}

const COUNTED: [Method; 5] = [
    Method::GetMultipleAccounts,
    Method::GetAccountInfo,
    Method::GetTransaction,
    Method::GetSignaturesForAddress,
    Method::GetSignatureStatus,
];

/// What a resting order costs the endpoint (spec §1.8, §1.9, §4), counted
/// over one minute of the default config with one order resting. Nothing
/// happening: twelve order-state reads (one `getMultipleAccounts` every 5 s)
/// and two account-state reads (every 30 s, two `getMultipleAccounts` each:
/// the ClientPrimary account, then it and the orders row's `SpotClientInfos`
/// account): 16 calls. A fill every ten seconds, each handed over by its
/// hint from its full notification: no `getTransaction`, and one
/// account-state read more per fill, 28 calls; the reads agree with the
/// table, so no page is asked.
#[tokio::test(start_paused = true)]
async fn the_calls_a_resting_order_costs_the_endpoint_in_a_minute() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let mark = |rpc: &ScriptedRpc| COUNTED.map(|m| (m, rpc.calls(m)));

    let before = mark(&rpc);
    tokio::time::sleep(Duration::from_secs(60) + A_LITTLE).await;
    assert_eq!(
        calls_since(&rpc, &before),
        [
            (Method::GetMultipleAccounts, 12 + 4),
            (Method::GetAccountInfo, 0),
            (Method::GetTransaction, 0),
            (Method::GetSignaturesForAddress, 0),
            (Method::GetSignatureStatus, 0),
        ]
    );
    assert!(drained_orders(&mut rx).is_empty());

    // Six fills of 0.005, two seconds after every other pass.
    let before = mark(&rpc);
    tokio::time::sleep(Duration::from_secs(2)).await;
    for n in 0..6_i64 {
        let signature = format!("SWAP{n}");
        let logs = swap_logs(700, 0, 5_000_000, 56, 5_000 + 4 * n, false);
        let slot = 905 + 10 * u64::try_from(n).unwrap();
        landed(&rpc, &signature, slot, logs.clone());
        let left = 60_000_000 - 5_000_000 * (n + 1);
        script_order_state(
            &rpc,
            &primary,
            slot + 1,
            5_004 + 4 * n,
            &[(700, 0, left, PX_RAW)],
        );
        assert!(feed.notify(&signature, slot, logs));
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    tokio::time::sleep(A_LITTLE).await;
    assert_eq!(
        calls_since(&rpc, &before),
        [
            (Method::GetMultipleAccounts, 12 + 4 + 2 * 6),
            (Method::GetAccountInfo, 0),
            (Method::GetTransaction, 0),
            (Method::GetSignaturesForAddress, 0),
            (Method::GetSignatureStatus, 0),
        ]
    );
    assert_eq!(drained_orders(&mut rx).len(), 6, "six maker fills");
    assert_eq!(client.table().entries[&(0, 700)].remaining, 30_000_000);
}

/// Spec §1.9 Table, Invariant 19: a fill line that names an entry with no
/// order sends the entry's report in place of its `OrderFilled`, which is
/// never emitted and has no fill report: `PARTIALLY_FILLED` with what the
/// table then holds, `FILLED` when nothing remains. The report is
/// cumulative, so the node books each fill once from it.
#[tokio::test]
async fn a_fill_of_an_entry_with_no_order_is_its_report_and_no_order_filled() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting = [(700, 0, 60_000_000, PX_RAW)];
    script_order_state(&rpc, &primary_address().await, 900, 5_000, &resting);
    let (mut client, mut rx, _cache, feed) = test_client_hinted(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);

    let mut reported = Vec::new();
    for (signature, qty, seq_no) in [("FIRST", 10_000_000, 5_000), ("LAST", 50_000_000, 5_004)] {
        let logs = swap_logs(700, 0, qty, 56, seq_no, false);
        landed(&rpc, signature, 905, logs.clone());
        let entries = client.table().entries;
        assert!(feed.notify(signature, 905, logs));
        eventually(|| client.table().entries != entries).await;
        eventually(|| client.task_count() == HINTED_TASKS).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(orders.is_empty(), "{signature}: {orders:?}");
        assert_eq!(reports.len(), 1, "{signature}");
        reported.push(report_shown(&reports[0]));
    }
    let shown = |status, filled: &str| {
        (
            "0-700".to_string(),
            None,
            status,
            "0.060000000".to_string(),
            filled.to_string(),
        )
    };
    assert_eq!(
        reported,
        [
            shown(OrderStatus::PartiallyFilled, "0.010000000"),
            shown(OrderStatus::Filled, "0.060000000"),
        ]
    );
    assert!(client.table().entries.is_empty(), "filled out");
    let fills = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert!(fills.is_empty(), "{fills:?}");
}

/// Spec §1.9 Settle: a read at a slot not past `base.slot`, or with a head
/// below `base.head`, is dropped with one `warn`, and `base` never moves
/// back. An endpoint whose backends differ in height answers one read from
/// behind the settled one, after the fill between them was applied and its
/// signature was dropped from the applied set. Settled, that read would
/// move the entry and `base` back, and the scan of the read after it would
/// apply the fill a second time.
#[tokio::test(start_paused = true)]
async fn a_read_not_past_the_base_is_dropped() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    // A fill of 0.01 at slot 903, applied by its hint.
    let fill = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FILL", 903, fill.clone());
    page(&rpc, &[("FILL", 903)]);
    assert!(feed.notify("FILL", 903, fill));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Filled", vid(700))]);

    // 5 s: a read past the fill. 10 s: it is settled, and the next read
    // comes from a backend still at slot 902, before the fill.
    script_order_state(&rpc, &primary, 910, 5_004, &[(700, 0, 50_000_000, PX_RAW)]);
    tokio::time::sleep(Duration::from_secs(4) + A_LITTLE).await;
    script_order_state(&rpc, &primary, 902, 5_000, &[(700, 0, 60_000_000, PX_RAW)]);
    tokio::time::sleep(PASS).await;
    assert_eq!(client.table().base[&0], (910, 5_004));

    // 15 s: the read from behind is dropped. 20 s and 25 s: reads past the
    // base again, which agree.
    script_order_state(&rpc, &primary, 920, 5_004, &[(700, 0, 50_000_000, PX_RAW)]);
    capture_logs();
    tokio::time::sleep(PASS).await;
    assert_eq!(client.table().base[&0], (910, 5_004), "never back");
    assert_eq!(client.table().entries[&(0, 700)].remaining, 50_000_000);
    let warns: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Warn && msg.contains("order-state read"))
        .map(|(_, msg)| msg)
        .collect();
    assert_eq!(warns.len(), 1, "{warns:?}");
    assert!(warns[0].contains("902"), "{}", warns[0]);

    tokio::time::sleep(2 * PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    assert_eq!(
        rpc.transaction_calls(),
        Vec::<String>::new(),
        "taken from its notification"
    );
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0);
    let fills = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert_eq!(fills.len(), 1, "one fill report for the one fill");
    let table = client.table();
    assert_eq!(table.entries[&(0, 700)].remaining, 50_000_000);
    assert_eq!(table.base[&0], (921, 5_004));
}

/// Spec §1.9 Read and Settle: `base` never moves back at `connect` either.
/// A `connect` with an empty table whose read is not past the `base` the
/// table kept does not take that read as the table.
#[tokio::test]
async fn a_connect_does_not_take_a_read_not_past_the_base_as_its_table() {
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state_row_kept(&rpc, &primary, 900, 5_000, &[]);
    let (mut client, _rx, _cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    assert_eq!(client.table().base[&0], (900, 5_000));
    client.disconnect().await.unwrap();

    // A backend behind the settled read answers the reconnect.
    script_order_state(&rpc, &primary, 890, 4_990, &[(700, 0, QTY_RAW, PX_RAW)]);
    capture_logs();
    client.connect().await.expect("reconnect");
    let table = client.table();
    assert_eq!(table.base[&0], (900, 5_000));
    assert!(table.entries.is_empty(), "{:?}", table.entries);
    let warned = captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Warn && msg.contains("order-state read"))
        .count();
    assert_eq!(warned, 1);
}

// ── Client: a cancel line's quantity (spec §1.9 Apply, the fifth row) ──

/// The `get_transaction` calls for `signature`.
fn reads_of(rpc: &ScriptedRpc, signature: &str) -> usize {
    let calls = rpc.transaction_calls();
    calls.iter().filter(|s| *s == signature).count()
}

/// `(venue_order_id, client_order_id, CANCELED, quantity, filled_qty)`.
fn canceled_report(
    order_id: i64,
    client_order_id: Option<&str>,
    quantity: &str,
    filled: &str,
) -> (String, Option<String>, OrderStatus, String, String) {
    (
        format!("0-{order_id}"),
        client_order_id.map(str::to_string),
        OrderStatus::Canceled,
        quantity.to_string(),
        filled.to_string(),
    )
}

/// Our cancel of bid 700, confirmed at `slot`: its tag-13 line at `seq_no`
/// says `left` was left of the order.
fn cancel_leaving(slot: u64, left: i64, seq_no: i64) -> SendScript {
    let line = SpotOrderCancelReport {
        seq_no,
        ..cancel_report(700, left)
    };
    SendScript::confirmed(slot, program_data_lines(&[bytemuck::bytes_of(&line)]))
}

/// Spec §1.9 Apply, the fifth row: a cancel's line says what was left of
/// the order. A fill of 0.01 landed that no feeder applied (its hint was
/// missed), and the strategy then cancels: the line leaves 0.05 where the
/// table holds 0.06. The entry goes, and the entry's report, `CANCELED`
/// with the 0.05 filled, takes the `OrderCanceled`'s place: the node books
/// the missed fill from it. The next reads agree with the table, so no scan
/// runs; the fill's own transaction, named by a late hint, names no entry
/// and gives nothing. One fill at the node, by one path.
#[tokio::test(start_paused = true)]
async fn a_cancel_that_left_less_than_the_table_held_reports_the_fill_no_feeder_applied() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let fill = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FILL", 905, fill.clone());
    page(&rpc, &[("FILL", 905)]);

    rpc.set_send_scripts(vec![cancel_leaving(907, 50_000_000, 5_004)]);
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    eventually(|| rpc.sent().len() == 1 && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "no OrderCanceled: {orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        canceled_report(700, Some("O-REST"), "0.100000000", "0.050000000")
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");

    // The reads after it hold no order, as the table: no scan.
    script_order_state_row_kept(&rpc, &primary, 910, 5_005, &[]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0);
    assert_eq!(client.table().base[&0], (910, 5_005));
    // The fill's transaction, named late.
    assert!(feed.notify("FILL", 905, fill));
    tokio::time::sleep(2 * PASS).await;
    assert_eq!(
        reads_of(&rpc, "FILL"),
        0,
        "taken from its notification, and left"
    );
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    let fills = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert!(fills.is_empty(), "{fills:?}");
}

/// `signature_poll_interval_ms` at its default: the pause between two
/// hand-overs of a transaction that waits (spec §1.9 Apply, the take-off
/// wait).
fn hand_over_pause() -> Duration {
    Duration::from_millis(DeriverseExecClientConfig::default().signature_poll_interval_ms)
}

/// The info records this thread logged of the take-off wait.
fn take_off_waits() -> Vec<String> {
    captured_logs()
        .into_iter()
        .filter(|(level, msg)| *level == log::Level::Info && msg.contains("[log:take-off-wait]"))
        .map(|(_, msg)| msg)
        .collect()
}

/// Spec §1.9 Apply, the take-off wait: the same fill and cancel, the fill's
/// notification coming just after the cancel's confirmation. The cancel's
/// transaction, whose line leaves 0.05 where the table holds 0.06, is not
/// applied at its poll's hand-over. The fill's hint applies the fill to the
/// entry: the order's maker `OrderFilled`, with its trade id and rebate. At
/// the next hand-over the line leaves what the table holds:
/// `OrderCanceled`. No status report.
#[tokio::test(start_paused = true)]
async fn a_cancel_that_left_less_than_the_table_held_waits_for_the_fill_its_hint_names() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let fill = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FILL", 905, fill.clone());
    rpc.set_send_scripts(vec![cancel_leaving(907, 50_000_000, 5_004)]);
    capture_logs();
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    // The cancel is confirmed: its poll reads its transaction and hands it
    // over.
    eventually(|| rpc.calls(Method::GetTransaction) == 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );
    assert_eq!(client.in_flight(), 1, "not applied yet");

    assert!(feed.notify("FILL", 905, fill));
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        shape(&orders),
        [("Filled", vid(700)), ("Canceled", vid(700))]
    );
    assert_eq!(
        fills_shown(&orders),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    for o in &orders {
        assert_eq!(o.client_order_id(), ClientOrderId::from("O-REST"));
    }
    assert!(client.table().entries.is_empty());
    assert_eq!(reads_of(&rpc, "FILL"), 0, "taken from its notification");
    let waits = take_off_waits();
    assert_eq!(waits.len(), 2, "held once, then applied: {waits:?}");
}

/// Spec §1.9 Apply, the take-off wait, with no fill arriving: the cancel's
/// transaction is handed over `HINT_ATTEMPTS` times,
/// `signature_poll_interval_ms` apart, and is applied at the last hand-over,
/// not before, as it is: the entry's `CANCELED` report in the
/// `OrderCanceled`'s place. Its reply is handed over again, not read again.
#[tokio::test(start_paused = true)]
async fn a_cancel_that_left_less_than_the_table_held_is_reported_at_its_last_hand_over() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    rpc.set_send_scripts(vec![cancel_leaving(907, 50_000_000, 5_004)]);
    capture_logs();
    // Confirmed at the first poll, one poll interval after the send.
    let confirmed = tokio::time::Instant::now() + hand_over_pause();
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    let last = confirmed + hand_over_pause() * (HINT_ATTEMPTS - 1);

    tokio::time::sleep_until(last - A_LITTLE).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );
    assert_eq!(client.table().entries.len(), 1, "not applied yet");
    assert_eq!(client.in_flight(), 1);

    tokio::time::sleep_until(last + A_LITTLE).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [canceled_report(
            700,
            Some("O-REST"),
            "0.100000000",
            "0.050000000"
        )]
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
    let signature = tx_signature(&rpc.sent()[0]);
    assert_eq!(reads_of(&rpc, &signature), 1);
    let waits = take_off_waits();
    assert_eq!(waits.len(), HINT_ATTEMPTS as usize, "{waits:?}");
    assert!(waits.iter().all(|w| w.contains(&signature)), "{waits:?}");
}

/// The same by a mass cancel (tag 17), for an entry with a known order and
/// for one with none: each line that left less than the table held sends
/// its entry's `CANCELED` report with what the line left.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_reports_each_entry_its_line_left_less_of() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // 700: `O-700`, 0.1, 0.06 remaining. 701: no order, 0.04.
    let (client, mut rx, _cache) = with_two_orders_on_chain(&rpc).await;
    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        mass_cancel_logs(&[(700, 50_000_000), (701, 30_000_000)]),
    )]);
    capture_logs();
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| rpc.sent().len() == 1 && client.task_count() == IDLE_TASKS).await;

    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [
            canceled_report(700, Some("O-700"), "0.100000000", "0.050000000"),
            canceled_report(701, None, "0.040000000", "0.010000000"),
        ]
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(errors_naming_sent(&rpc, 0), Vec::<String>::new());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// The take-off wait of a mass cancel: its line for bid 700 leaves what the
/// table holds, its line for bid 701 leaves 0.05 where the table holds
/// 0.06. The whole transaction waits, the exact line with it. A fill of 701
/// by another party, notified during the wait, is 701's maker
/// `OrderFilled`; the next hand-over applies the mass cancel: each order's
/// `OrderCanceled`, in line order. No status report.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_with_a_line_that_left_less_than_the_table_held_waits_whole() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting = [(700, 0, 60_000_000, PX_RAW), (701, 0, 60_000_000, PX_RAW)];
    script_order_state(&rpc, &primary_address().await, 900, 5_000, &resting);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    for (order_id, _, _, _) in resting {
        let id = format!("O-{order_id}");
        cache_open(&cache, &gtc(&id, spot, OrderSide::Buy), order_id);
    }
    client.connect().await.expect("connect");
    drain(&mut rx);
    let fill = swap_logs(701, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FILL", 905, fill.clone());
    rpc.set_send_scripts(vec![SendScript::confirmed(
        907,
        mass_cancel_logs_from(5_004, &[(700, 60_000_000), (701, 50_000_000)]),
    )]);
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| rpc.calls(Method::GetTransaction) == 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "the exact line waits too: {reports:?} {orders:?}"
    );

    assert!(feed.notify("FILL", 905, fill));
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        shape(&orders),
        [
            ("Filled", vid(701)),
            ("Canceled", vid(700)),
            ("Canceled", vid(701))
        ]
    );
    assert_eq!(
        fills_shown(&orders),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    let named: Vec<ClientOrderId> = orders.iter().map(OrderEventAny::client_order_id).collect();
    assert_eq!(named, ["O-701", "O-700", "O-701"].map(ClientOrderId::from));
    assert!(client.table().entries.is_empty());
}

/// The same by the program's revoke in another party's transaction (tag
/// 14). A first fill of 0.01 was not applied. A second swap, handed over by
/// its hint, fills 0.04999999 and the program revokes what is left, 10 raw
/// units by its line. The second fill is the order's maker `OrderFilled`;
/// the revoke's line left less than the table then held, so the report,
/// `CANCELED` with all but those 10 units filled, takes the
/// `OrderCanceled`'s place, and the node books the first fill from it.
#[tokio::test(start_paused = true)]
async fn a_revoke_that_left_less_than_the_table_held_reports_the_fill_no_feeder_applied() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    landed(
        &rpc,
        "FIRST",
        905,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    let second = swap_logs_leaving(700, 0, 49_999_990, 56, 5_004, Some(10));
    landed(&rpc, "SECOND", 906, second.clone());
    assert!(feed.notify("SECOND", 906, second));
    eventually(|| client.table().entries.is_empty()).await;
    eventually(|| client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);

    assert_eq!(shape(&orders), [("Filled", vid(700))], "no OrderCanceled");
    assert_eq!(
        fills_shown(&orders),
        [maker_usdc(
            "0-5005-M",
            "0.049999990",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        canceled_report(700, Some("O-REST"), "0.100000000", "0.099999990")
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new());
}

/// The take-off wait of a revoke: the same two swaps, both notified, SECOND
/// first. SECOND fills 0.04999999 and its revoke leaves 10 raw units where
/// the table would then hold 0.01000001: it is not applied. FIRST, notified
/// during the wait, is the order's maker `OrderFilled` of 0.01. SECOND's
/// next hand-over is its own `OrderFilled`, then `OrderCanceled`: each fill
/// with its trade id and rebate, in ledger order, and no status report.
#[tokio::test(start_paused = true)]
async fn a_revoke_that_left_less_than_the_table_held_waits_for_the_earlier_fill_its_hint_names() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let first = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FIRST", 905, first.clone());
    let second = swap_logs_leaving(700, 0, 49_999_990, 56, 5_004, Some(10));
    landed(&rpc, "SECOND", 906, second.clone());
    assert!(feed.notify("SECOND", 906, second));
    // SECOND's hand-over waits.
    eventually(|| client.task_count() == HINTED_TASKS + 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );

    assert!(feed.notify("FIRST", 905, first));
    eventually(|| client.table().entries.is_empty() && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        shape(&orders),
        [
            ("Filled", vid(700)),
            ("Filled", vid(700)),
            ("Canceled", vid(700))
        ]
    );
    assert_eq!(
        fills_shown(&orders),
        [
            maker_usdc("0-5001-M", "0.010000000", PX, "-0.00005600 USDC"),
            maker_usdc("0-5005-M", "0.049999990", PX, "-0.00005600 USDC"),
        ]
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(rpc.transaction_calls(), Vec::<String>::new());
}

/// The take-off wait of a hinted transaction that a settle's scan applies
/// meanwhile. FIRST (slot 905) and SECOND (906) are the swaps above; no
/// notification names FIRST. The read at 5 s (slot 910, sequence head
/// 5 008) holds no order. SECOND, notified at 9.6 s, waits. The pass at
/// 10 s settles the read: the scan applies FIRST, then SECOND (two maker
/// `OrderFilled`s, then `OrderCanceled`); the read agrees, and the applied
/// signatures at or below slot 910 are dropped, SECOND's with them.
/// SECOND's next hand-over, at 10.1 s, is the hint's again: its lines name
/// no entry now, so it is left for the scan; or, with the submit of
/// `O-LATE` open on the instrument, kept for that submit's outcome, after
/// which (10.6 s) it is handed over again and left. No event comes of it
/// either way, and SECOND is read once, by the scan.
#[tokio::test(start_paused = true)]
async fn a_waiting_hinted_transaction_the_scan_applies_first_is_kept_or_left_and_gives_nothing() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for open_submit in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
        let connected = tokio::time::Instant::now();
        let first = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
        landed(&rpc, "FIRST", 905, first);
        let second = swap_logs_leaving(700, 0, 49_999_990, 56, 5_004, Some(10));
        landed(&rpc, "SECOND", 906, second.clone());
        page(&rpc, &[("SECOND", 906), ("FIRST", 905)]);
        script_order_state_row_kept(&rpc, &primary, 910, 5_008, &[]);
        tokio::time::sleep_until(connected + A_LITTLE).await;
        if open_submit {
            // Sent at 0.1 s, first polled at 0.6 s; its status reads as
            // unknown until 10.6 s.
            let mut late = SendScript::confirmed(912, resting_logs(800, 0, PX_RAW));
            let mut status = vec![None; 20];
            status.push(Some(confirmed_status(912, None)));
            late.status = Seq::of(status);
            rpc.set_send_scripts(vec![late]);
            submit(&client, &cache, &gtc("O-LATE", spot, OrderSide::Buy));
            eventually(|| rpc.sent().len() == 1).await;
            assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);
        }
        let hinted_second = |what: &str| {
            captured_logs()
                .into_iter()
                .filter(|(level, msg)| {
                    *level == log::Level::Info
                        && msg.contains("hinted tx SECOND")
                        && msg.contains(what)
                })
                .count()
        };

        // 9.6 s: SECOND is notified, handed over, and waits.
        tokio::time::sleep_until(connected + 2 * PASS - 4 * A_LITTLE).await;
        capture_logs();
        assert!(feed.notify("SECOND", 906, second));
        eventually(|| take_off_waits().len() == 1).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(
            reports.is_empty() && orders.is_empty(),
            "open submit {open_submit}: {reports:?} {orders:?}"
        );

        // 10 s: the settle's scan applies FIRST, then SECOND.
        tokio::time::sleep_until(connected + 2 * PASS + A_LITTLE / 2).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(reports.is_empty(), "open submit {open_submit}: {reports:?}");
        assert_eq!(
            shape(&orders),
            [
                ("Filled", vid(700)),
                ("Filled", vid(700)),
                ("Canceled", vid(700))
            ],
            "open submit {open_submit}"
        );
        assert_eq!(
            fills_shown(&orders),
            [
                maker_usdc("0-5001-M", "0.010000000", PX, "-0.00005600 USDC"),
                maker_usdc("0-5005-M", "0.049999990", PX, "-0.00005600 USDC"),
            ],
            "open submit {open_submit}"
        );
        let table = client.table();
        assert!(table.entries.is_empty(), "open submit {open_submit}");
        assert_eq!(table.base[&0], (910, 5_008));

        // 10.1 s: SECOND's next hand-over names no entry.
        tokio::time::sleep_until(connected + 2 * PASS + 2 * A_LITTLE).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(
            reports.is_empty() && orders.is_empty(),
            "open submit {open_submit}: {reports:?} {orders:?}"
        );
        let kept = hinted_second("kept for the placement's outcome");
        let left = hinted_second("left unapplied, for the scan");
        assert_eq!(
            (kept, left),
            (usize::from(open_submit), usize::from(!open_submit))
        );
        let waits = take_off_waits();
        assert_eq!(waits.len(), 2, "open submit {open_submit}: {waits:?}");
        assert!(waits[1].contains("not applied by it"), "{}", waits[1]);

        if open_submit {
            // 10.6 s: O-LATE's outcome; SECOND is handed over again, and left.
            tokio::time::sleep_until(connected + 2 * PASS + 7 * A_LITTLE).await;
            let (reports, orders) = drained_reports(&mut rx);
            assert!(reports.is_empty(), "{reports:?}");
            assert_eq!(shape(&orders), [("Accepted", vid(800))]);
            assert_eq!(hinted_second("left unapplied, for the scan"), 1);
            assert_eq!(
                client.table().entries.keys().collect::<Vec<_>>(),
                [&(0, 800)]
            );
        }
        assert_eq!(reads_of(&rpc, "SECOND"), 1, "open submit {open_submit}");
        assert_eq!(reads_of(&rpc, "FIRST"), 1, "open submit {open_submit}");
        assert_eq!(
            client.task_count(),
            HINTED_TASKS,
            "open submit {open_submit}"
        );
    }
}

/// Spec §1.9 Fill record: every status report the client sends carries the
/// `FillReport` of each `OrderFilled` the client emitted under the report's
/// venue order id, oldest first (`ExecutionReport::OrderWithFills`); the
/// report of an order with no recorded fill is `ExecutionReport::Order`.
/// Bids 700, 701 and 702 of cached orders rest, 0.06 of 0.1 each. Hints fill
/// 700 for 0.01, 701 for 0.01, then 700 for 0.02 more: three `OrderFilled`s.
/// A mass cancel's lines each leave less than the table holds, so each
/// order's `CANCELED` report takes its `OrderCanceled`'s place: 700's
/// carries its two fills, 701's its one, 702's none.
#[tokio::test(start_paused = true)]
async fn a_status_report_carries_the_fills_recorded_under_its_venue_order_id() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting = [
        (700, 0, 60_000_000, PX_RAW),
        (701, 0, 60_000_000, PX_RAW),
        (702, 0, 60_000_000, PX_RAW),
    ];
    script_order_state(&rpc, &primary_address().await, 900, 5_000, &resting);
    let (mut client, mut rx, cache, feed) = test_client_hinted(rpc.clone());
    for (order_id, _, _, _) in resting {
        let id = format!("O-{order_id}");
        cache_open(&cache, &gtc(&id, spot, OrderSide::Buy), order_id);
    }
    client.connect().await.expect("connect");
    drain(&mut rx);
    for (signature, slot, order_id, qty, seq_no) in [
        ("A", 905, 700, 10_000_000, 5_000),
        ("B", 906, 701, 10_000_000, 5_004),
        ("C", 907, 700, 20_000_000, 5_008),
    ] {
        let logs = swap_logs(order_id, 0, qty, 56, seq_no, false);
        landed(&rpc, signature, slot, logs.clone());
        let entries = client.table().entries;
        assert!(feed.notify(signature, slot, logs));
        eventually(|| client.table().entries != entries).await;
        eventually(|| client.task_count() == HINTED_TASKS).await;
    }
    assert_eq!(
        shape(&drained_orders(&mut rx)),
        [
            ("Filled", vid(700)),
            ("Filled", vid(701)),
            ("Filled", vid(700))
        ]
    );
    let recorded = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    let trade_ids: Vec<String> = recorded.iter().map(|r| r.trade_id.to_string()).collect();
    assert_eq!(trade_ids, ["0-5001-M", "0-5005-M", "0-5009-M"]);

    rpc.set_send_scripts(vec![SendScript::confirmed(
        TX_SLOT,
        mass_cancel_logs(&[(700, 20_000_000), (701, 40_000_000), (702, 50_000_000)]),
    )]);
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    eventually(|| rpc.sent().len() == 1 && client.task_count() == HINTED_TASKS).await;

    let mut orders = Vec::new();
    let mut reports = Vec::new();
    for e in drain(&mut rx) {
        match e {
            ExecutionEvent::Order(o) => orders.push(o),
            ExecutionEvent::Report(ExecutionReport::Order(r)) => {
                reports.push((report_shown(&r), None));
            }
            ExecutionEvent::Report(ExecutionReport::OrderWithFills(r, fills)) => {
                reports.push((report_shown(&r), Some(fills)));
            }
            _ => {}
        }
    }
    assert!(orders.is_empty(), "no OrderCanceled: {orders:?}");
    assert_eq!(
        reports,
        [
            (
                canceled_report(700, Some("O-700"), "0.100000000", "0.080000000"),
                Some(vec![recorded[0].clone(), recorded[2].clone()])
            ),
            (
                canceled_report(701, Some("O-701"), "0.100000000", "0.060000000"),
                Some(vec![recorded[1].clone()])
            ),
            (
                canceled_report(702, Some("O-702"), "0.100000000", "0.050000000"),
                None
            ),
        ]
    );
    assert!(client.table().entries.is_empty());
}

/// Spec §1.9 Settle and Apply, with a read between the fill and the cancel.
/// The fill of 0.01 is not applied; a read after it holds 0.05; the cancel
/// lands after that read and is applied before the read is settled, and its
/// line reports the fill. The read's settle then finds the table, as of its
/// head, with the 0.06 the client held: it differs, the scan applies the
/// fill's transaction, whose line names no entry and gives nothing, and the
/// re-base has no entry to move and reports nothing. The reads after agree.
/// The fill reaches the node once, by the cancel's report.
#[tokio::test(start_paused = true)]
async fn a_read_between_a_fill_no_feeder_applied_and_its_cancel_reports_nothing_twice() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    landed(
        &rpc,
        "FILL",
        905,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    page(&rpc, &[("FILL", 905)]);
    script_order_state(&rpc, &primary, 910, 5_004, &[(700, 0, 50_000_000, PX_RAW)]);
    tokio::time::sleep(PASS + A_LITTLE).await;
    assert!(drain(&mut rx).is_empty(), "the read is taken, not settled");

    rpc.set_send_scripts(vec![cancel_leaving(912, 50_000_000, 5_004)]);
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    eventually(|| rpc.sent().len() == 1 && client.task_count() == IDLE_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        canceled_report(700, Some("O-REST"), "0.100000000", "0.050000000")
    );
    script_order_state_row_kept(&rpc, &primary, 915, 5_005, &[]);

    // 10 s: the settle of the read from before the cancel.
    tokio::time::sleep(PASS).await;
    assert_eq!(reads_of(&rpc, "FILL"), 1, "the scan read the fill");
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    assert_eq!(client.table().base[&0], (910, 5_004));

    // 15 s on: the reads after the cancel agree; no page is asked again.
    tokio::time::sleep(3 * PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        orders.is_empty() && reports.is_empty(),
        "{orders:?} {reports:?}"
    );
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    assert_eq!(reads_of(&rpc, "FILL"), 1);
    let table = client.table();
    assert!(table.entries.is_empty());
    assert_eq!(table.base[&0].1, 5_005);
    let fills = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert!(fills.is_empty(), "{fills:?}");
}

/// The take-off wait with a read settled inside it. The fill of 0.01 is not
/// applied and no notification names it; the read at 5 s (slot 910,
/// sequence head 5 004) holds 0.05. The cancel, sent at 9.1 s and confirmed
/// at its first poll at 9.6 s, leaves
/// 0.05 where the table holds 0.06: it waits. The pass at 10 s settles the
/// read: it differs from the table, the scan of (900, 910] applies the fill
/// to the entry, which is the order's maker `OrderFilled`, and the read then
/// agrees. The cancel's next hand-over, at 10.1 s, leaves what the table
/// holds: `OrderCanceled`. No status report.
#[tokio::test(start_paused = true)]
async fn a_read_settled_while_a_cancel_waits_has_its_scan_apply_the_fill_to_the_entry() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let connected = tokio::time::Instant::now();
    landed(
        &rpc,
        "FILL",
        905,
        swap_logs(700, 0, 10_000_000, 56, 5_000, false),
    );
    page(&rpc, &[("FILL", 905)]);
    script_order_state(&rpc, &primary, 910, 5_004, &[(700, 0, 50_000_000, PX_RAW)]);
    tokio::time::sleep_until(connected + PASS + A_LITTLE).await;
    assert!(drain(&mut rx).is_empty(), "the read is taken, not settled");

    tokio::time::sleep_until(connected + 2 * PASS - 9 * A_LITTLE).await;
    rpc.set_send_scripts(vec![cancel_leaving(912, 50_000_000, 5_004)]);
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    eventually(|| rpc.calls(Method::GetTransaction) == 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );

    // 10 s: the settle's scan applies the fill to the entry.
    tokio::time::sleep_until(connected + 2 * PASS + A_LITTLE / 2).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(shape(&orders), [("Filled", vid(700))]);
    assert_eq!(
        fills_shown(&orders),
        [maker_usdc(
            "0-5001-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    let table = client.table();
    assert_eq!(table.entries[&(0, 700)].remaining, 50_000_000);
    assert_eq!(table.base[&0], (910, 5_004));
    assert_eq!(client.in_flight(), 1, "the cancel still waits");

    // 10.1 s: the cancel's next hand-over.
    tokio::time::sleep_until(connected + 2 * PASS + 2 * A_LITTLE).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(shape(&orders), [("Canceled", vid(700))]);
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// The take-off wait, with a read past the cancel settled inside it: the
/// scan applies the waiting transaction first. The cancel, sent at 0.1 s and
/// first polled at 0.6 s, landed at slot 907; its status reads as unknown
/// until 9.6 s, and its line
/// (`seq_no` 5 004) leaves 0.05 where the table holds 0.06: it waits. The
/// read at 5 s (slot 910, sequence head 5 005) holds no order. The pass at
/// 10 s settles it: the scan of (900, 910] applies the fill, the order's
/// maker `OrderFilled`, then the cancel's own transaction as the ledger's
/// cancel: `OrderCanceled`, and its ledger entry is terminal. The cancel's
/// next hand-over, at 10.1 s, adds nothing, by one of two paths:
///
/// - the read agrees: `base = (910, 5 005)`, and the applied signatures at
///   or below slot 910 are dropped, the cancel's with them. The hand-over
///   applies the transaction again, as no entry of the ledger now: its
///   tag-13 line is below the base head and is not read. No event; the end
///   of the wait is logged as an apply with no event;
/// - `torn`: the table also holds bid 701, which the read lacks. The read
///   is dropped (the instrument was not marked), `base` stays, and nothing
///   is dropped from the applied signatures: the hand-over finds the
///   cancel's applied and does nothing; the end of the wait is logged as
///   not applied by it.
///
/// Either way one `OrderCanceled`, no `OrderCancelRejected`, no status
/// report, no error, and the cancel's transaction is read twice.
#[tokio::test(start_paused = true)]
async fn a_waiting_cancel_whose_transaction_the_scan_applies_first_is_applied_once() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    for torn in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let mut resting = vec![(700, 0, 60_000_000, PX_RAW)];
        if torn {
            resting.push((701, 0, 60_000_000, PX_RAW));
        }
        script_order_state(&rpc, &primary, 900, 5_000, &resting);
        let (mut client, mut rx, cache) = test_client(rpc.clone());
        cache_open(&cache, &gtc("O-REST", spot, OrderSide::Buy), 700);
        client.connect().await.expect("connect");
        drain(&mut rx);
        let connected = tokio::time::Instant::now();
        landed(
            &rpc,
            "FILL",
            905,
            swap_logs(700, 0, 10_000_000, 56, 5_000, false),
        );
        script_order_state_row_kept(&rpc, &primary, 910, 5_005, &[]);
        let mut late = cancel_leaving(907, 50_000_000, 5_004);
        let mut status = vec![None; 18];
        status.push(Some(confirmed_status(907, None)));
        late.status = Seq::of(status);
        rpc.set_send_scripts(vec![late]);
        tokio::time::sleep_until(connected + A_LITTLE).await;
        capture_logs();
        client
            .cancel_order(cancel(spot, "O-REST", vid(700)))
            .unwrap();
        eventually(|| rpc.sent().len() == 1).await;
        let signature = tx_signature(&rpc.sent()[0]);
        page(&rpc, &[(&signature, 907), ("FILL", 905)]);

        // 9.6 s: the cancel is confirmed, and waits.
        tokio::time::sleep_until(connected + 2 * PASS - 3 * A_LITTLE).await;
        assert_eq!(reads_of(&rpc, &signature), 1, "torn {torn}");
        let (reports, orders) = drained_reports(&mut rx);
        assert!(
            reports.is_empty() && orders.is_empty(),
            "torn {torn}: {reports:?} {orders:?}"
        );

        // 10 s: the settle's scan applies the fill, then the cancel.
        tokio::time::sleep_until(connected + 2 * PASS + A_LITTLE / 2).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(reports.is_empty(), "torn {torn}: {reports:?}");
        assert_eq!(
            shape(&orders),
            [("Filled", vid(700)), ("Canceled", vid(700))],
            "torn {torn}"
        );
        assert_eq!(
            fills_shown(&orders),
            [maker_usdc(
                "0-5001-M",
                "0.010000000",
                PX,
                "-0.00005600 USDC"
            )],
            "torn {torn}"
        );
        assert_eq!(client.in_flight(), 0, "torn {torn}: terminal");
        let table = client.table();
        if torn {
            assert_eq!(drops_holding("0-701").len(), 1, "the read is dropped");
            assert_eq!(table.base[&0], (900, 5_000));
            assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&(0, 701)]);
        } else {
            assert_eq!(table.base[&0], (910, 5_005));
            assert!(table.entries.is_empty());
        }

        // 10.1 s: the cancel's next hand-over adds nothing.
        tokio::time::sleep_until(connected + 2 * PASS + 3 * A_LITTLE).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(
            reports.is_empty() && orders.is_empty(),
            "torn {torn}: {reports:?} {orders:?}"
        );
        assert_eq!(client.task_count(), IDLE_TASKS, "torn {torn}");
        assert_eq!(
            reads_of(&rpc, &signature),
            2,
            "torn {torn}: its poll's read, and the scan's"
        );
        assert_eq!(errors_naming_sent(&rpc, 0), Vec::<String>::new());
        let waits = take_off_waits();
        assert_eq!(
            waits.len(),
            2,
            "torn {torn}: held once, then ended: {waits:?}"
        );
        let ended = if torn {
            "not applied by it: applied before"
        } else {
            "applied with no event"
        };
        assert!(waits[1].contains(ended), "torn {torn}: {}", waits[1]);
    }
}

/// Spec §1.9 Apply, the fifth row: a line that left more than the table
/// holds is one `error`, and the order's `OrderCanceled` all the same; one
/// that left as much is the `OrderCanceled` and no error.
#[tokio::test]
async fn a_cancel_that_left_more_than_the_table_held_is_one_error_and_the_cancel() {
    let spot = spot_id().await;
    for (left, errors) in [(70_000_000, 1), (60_000_000, 0)] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
        rpc.set_send_scripts(vec![cancel_leaving(TX_SLOT, left, 5_000)]);
        capture_logs();
        client
            .cancel_order(cancel(spot, "O-REST", vid(700)))
            .unwrap();
        eventually(|| rpc.sent().len() == 1 && client.task_count() == IDLE_TASKS).await;
        let (reports, orders) = drained_reports(&mut rx);
        assert!(reports.is_empty(), "left {left}: {reports:?}");
        assert_eq!(shape(&orders), [("Canceled", vid(700))], "left {left}");
        assert_eq!(orders[0].client_order_id(), ClientOrderId::from("O-REST"));
        assert_eq!(errors_naming_sent(&rpc, 0).len(), errors, "left {left}");
        assert!(client.table().entries.is_empty());
    }
}

// ── Client: the table at a `connect` with an open submit (spec §1.9 Read) ──

/// Spec §1.9 Read: a `connect` with an empty table takes its read as the
/// table, the orders of an instrument with an open submit left out. The
/// client was disconnected with a submit still in flight; the submit landed
/// and a swap filled 0.04 of its order while it was away. At `connect` the
/// read holds that order for 0.06, and it is no entry: its instrument has
/// an open submit, which may have placed it. The submit's poll, restarted,
/// applies its transaction: `OrderAccepted`, and the entry under the
/// submit's own order, for the 0.1 its own logs left. The next settle
/// re-bases on the read: one `PARTIALLY_FILLED` report with the 0.04, once.
#[tokio::test(start_paused = true)]
async fn a_connect_with_an_empty_table_leaves_out_the_orders_of_an_instrument_with_an_open_submit()
{
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state(&rpc, &primary, 900, 5_000, &[]);
    // The submit's status reads as unknown for its first five polls: two
    // before the disconnect, the first 0.5 s after the send.
    let mut late = SendScript::confirmed(905, resting_logs(700, 0, PX_RAW));
    let mut status = vec![None; 5];
    status.push(Some(confirmed_status(905, None)));
    late.status = Seq::of(status);
    rpc.set_send_scripts(vec![late]);
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    drain(&mut rx);
    submit(&client, &cache, &gtc("O-LATE", spot, OrderSide::Buy));
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Submitted", None)]);
    client.disconnect().await.unwrap();
    assert_eq!(client.in_flight(), 1, "retained");

    let submit_signature = tx_signature(&rpc.sent()[0]);
    landed(
        &rpc,
        "SWAP",
        906,
        swap_logs(700, 0, 40_000_000, 56, 5_002, false),
    );
    page(&rpc, &[("SWAP", 906), (&submit_signature, 905)]);
    script_order_state(&rpc, &primary, 910, 5_006, &[(700, 0, 60_000_000, PX_RAW)]);
    client.connect().await.expect("reconnect");
    let table = client.table();
    assert_eq!(table.entries, BTreeMap::new(), "left to its open submit");
    assert_eq!(table.base[&0], (910, 5_006));
    assert!(drained_orders(&mut rx).is_empty());

    // The submit's poll confirms 1.5 s after the reconnect.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(shape(&events), [("Accepted", vid(700))]);
    assert_eq!(events[0].client_order_id(), ClientOrderId::from("O-LATE"));
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        client.table().entries[&(0, 700)],
        entry(0, PX_RAW, QTY_RAW, QTY_RAW)
    );

    // The first read after the reconnect, then its settle.
    tokio::time::sleep(2 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(events.is_empty(), "{events:?}");
    assert_eq!(reports.len(), 1);
    assert_eq!(
        report_shown(&reports[0]),
        (
            "0-700".to_string(),
            Some("O-LATE".to_string()),
            OrderStatus::PartiallyFilled,
            "0.100000000".to_string(),
            "0.040000000".to_string()
        )
    );
    assert_eq!(client.table().entries[&(0, 700)].remaining, 60_000_000);
    tokio::time::sleep(3 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
}

/// Spec §1.9 Read and Apply: an open submit is one a poll can still
/// resolve, as this `connect` finds it. A submit this `connect` leaves
/// unpolled (its order is no more in the cache) is none: the orders of its
/// instrument are taken into the table.
#[tokio::test(start_paused = true)]
async fn a_submit_this_connect_leaves_unpolled_holds_no_order_out_of_the_table() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state(&rpc, &primary, 900, 5_000, &[]);
    rpc.set_send_scripts(vec![pending_script()]);
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    client.connect().await.expect("connect");
    submit(
        &client,
        &cache,
        &ioc_buy("O-PEND", spot, Quantity::from("0.200000000")),
    );
    eventually(|| rpc.sent().len() == 1).await;
    client.disconnect().await.unwrap();
    // The node's cache is gone: the pending submit's order with it.
    cache.borrow_mut().reset();
    drain(&mut rx);

    let resting = [(705, 1, 40_000_000, 77_000_000_000)];
    script_order_state(&rpc, &primary, 910, 5_003, &resting);
    client.connect().await.expect("reconnect");
    assert_eq!(client.in_flight(), 1, "retained, and not polled");
    let table = client.table();
    assert_eq!(table.entries.keys().collect::<Vec<_>>(), [&(0, 705)]);
    assert_eq!(table.base[&0], (910, 5_003));
}

// ── Client: a held order in the table as of a head (spec §1.9 Apply, Settle) ──

/// The logs of our mass cancel of instrument 0: its tag-16 line at
/// `seq_no`, then one tag-17 line per `(order_id, qty)` at the sequence
/// numbers after it, the `qty` what was left of the order.
fn mass_cancel_logs_from(seq_no: i64, orders: &[(i64, i64)]) -> Vec<String> {
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: ClientId(65),
        seq_no,
        ..Default::default()
    };
    let lines: Vec<SpotMassCancelReport> = (seq_no + 1..)
        .zip(orders)
        .map(|(seq_no, &(order_id, qty))| SpotMassCancelReport {
            tag: log_type::SPOT_MASS_CANCEL,
            order_id,
            qty,
            seq_no,
            ..Default::default()
        })
        .collect();
    let mut reports = vec![bytemuck::bytes_of(&head)];
    reports.extend(lines.iter().map(bytemuck::bytes_of));
    program_data_lines(&reports)
}

/// What rests of bid 40, and what `O-LATE`'s submit placed as bid 41.
const REST_40: i64 = 5_000_000;
const PLACED_41: i64 = 50_000_000;

/// A client 5.1 s or more after `connect`, on instrument 0, with a mass
/// cancel applied before the submit of an order it took off, and a read
/// taken between the two on chain:
///
/// - bid 40, of the cached order `O-40`, rested with 0.005 left; `base =
///   (990, 95)`;
/// - the submit of `O-LATE` (send 0) landed at slot 1000: `P` (`seq_no`
///   100, order 41, 0.05) and `N` (101, 0.05). Its transaction is readable
///   at its 15th read, 7 s in, and is not applied yet;
/// - the mass cancel (send 1) landed at slot 1002: tag 16 (`seq_no` 110),
///   order 40 (111, 0.005 left), order 41 (112, `left` left). It is applied:
///   `O-40` is canceled, and order 41 is held;
/// - the pass at 5 s took the read at slot 1001, from before the mass
///   cancel: sequence head `head`, bid 40 with 0.005 and bid 41 with `left`;
/// - the pass at 10 s will settle that read, and take the one at slot 1003:
///   sequence head 113, no order.
async fn with_a_held_order_and_a_read_between(
    rpc: &Arc<ScriptedRpc>,
    left: i64,
    head: i64,
) -> (DeriverseExecutionClient, UnboundedReceiver<ExecutionEvent>) {
    let spot = spot_id().await;
    let primary = primary_address().await;
    script_order_state(rpc, &primary, 990, 95, &[(40, 0, REST_40, PX_RAW)]);
    let place = SpotPlaceOrderReport {
        ioc: 0,
        order_id: 41,
        seq_no: 100,
        ..place_report(PLACED_41)
    };
    let new = SpotNewOrderReport {
        seq_no: 101,
        ..new_order_report(PLACED_41)
    };
    let placed = program_data_lines(&[bytemuck::bytes_of(&place), bytemuck::bytes_of(&new)]);
    let mut late = SendScript::confirmed(1_000, Vec::new());
    let mut answers = vec![None; 14];
    let count = venue_invocations(&placed);
    answers.push(Some((1_000, None, placed, count)));
    late.transaction = Seq::of(answers);
    let mass = SendScript::confirmed(
        1_002,
        mass_cancel_logs_from(110, &[(40, REST_40), (41, left)]),
    );
    rpc.set_send_scripts(vec![late, mass]);
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    cache_open(&cache, &gtc("O-40", spot, OrderSide::Buy), 40);
    client.connect().await.expect("connect");
    drain(&mut rx);
    let table = client.table();
    assert_eq!(table.base, BTreeMap::from([(0, (990, 95))]));
    let resting = entry(0, PX_RAW, QTY_RAW, REST_40);
    assert_eq!(table.entries, BTreeMap::from([((0, 40), resting)]));

    let order = limit(
        "O-LATE",
        spot,
        OrderSide::Buy,
        Quantity::from("0.050000000"),
        TimeInForce::Gtc,
        NO_FLAGS,
    );
    submit(&client, &cache, &order);
    // The submit's first read of its transaction, which is empty.
    eventually(|| rpc.calls(Method::GetTransaction) == 1).await;
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    let events = order_events(&mut rx, 2).await;
    assert_eq!(
        shape(&events),
        [("Submitted", None), ("Canceled", vid(40))],
        "the mass cancel is applied first"
    );
    assert_eq!(events[1].client_order_id(), ClientOrderId::from("O-40"));
    let table = client.table();
    assert!(table.entries.is_empty() && table.canceled.contains_key(&(0, 41)));

    let between = [(40, 0, REST_40, PX_RAW), (41, 0, left, PX_RAW)];
    script_order_state(rpc, &primary, 1_001, head, &between);
    tokio::time::sleep(PASS + A_LITTLE).await;
    assert!(drain(&mut rx).is_empty(), "the submit is not applied yet");
    script_order_state_row_kept(rpc, &primary, 1_003, 113, &[]);
    (client, rx)
}

/// The error records this thread logged.
fn errors_logged() -> Vec<String> {
    errors_holding("")
}

/// Spec §1.9 Apply and Settle: for the table as of a head, an order a held
/// line took out at its submit is an entry from its `N` to the held line.
/// The read between the submit and the mass cancel (sequence head 102)
/// holds both orders. When it is settled both transactions are applied, in
/// the other order, and the table holds neither order: as of 102 it holds
/// bid 40, whose line of `seq_no` 111 is undone, and bid 41 with the 0.05
/// its `N` left, taken out by the held line of `seq_no` 112. The read
/// agrees: no signature page is asked, nothing is re-based or reported, and
/// order 41 is no entry. The node holds `O-LATE` accepted, then canceled.
#[tokio::test(start_paused = true)]
async fn a_read_between_a_submit_and_the_cancel_applied_before_it_agrees_with_the_table() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    capture_logs();
    let (client, mut rx) = with_a_held_order_and_a_read_between(&rpc, PLACED_41, 102).await;

    // 7 s: the submit is applied. 10 s: the read between is settled.
    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(
        shape(&events),
        [("Accepted", vid(41)), ("Canceled", vid(41))]
    );
    for e in &events {
        assert_eq!(e.client_order_id(), ClientOrderId::from("O-LATE"));
    }
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert!(shown.is_empty(), "no report: {shown:?}");
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0, "no scan");
    let table = client.table();
    assert!(
        table.entries.is_empty() && table.canceled.is_empty(),
        "{table:?}"
    );
    assert_eq!(table.base[&0], (1_001, 102));
    assert_eq!(client.in_flight(), 0, "terminal");

    // 15 s and 20 s: the reads from after the mass cancel agree as well.
    tokio::time::sleep(2 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 0);
    let table = client.table();
    assert!(table.entries.is_empty(), "{table:?}");
    assert_eq!(table.base[&0].1, 113);
    assert_eq!(errors_logged(), Vec::<String>::new());
}

/// The same with a fill between: another party's swap (`seq_no` 102 to
/// 105, slot 1001) took 0.02 of bid 41 before the mass cancel, whose line
/// left 0.03. The submit, applied after the mass cancel, is `OrderAccepted`
/// and the order's report, `CANCELED` with the 0.02 filled, in the
/// `OrderCanceled`'s place: the node books the fill from it. The read
/// between (sequence head 106) holds bid 41 with 0.03, and the table as of
/// 106 holds it with the 0.05 its `N` left: they differ. The scan reads the
/// swap, whose line names no entry and gives nothing, and the re-base has
/// no entry to move: no report, no entry, no error. The reads after agree.
/// The fill reaches the node once.
#[tokio::test(start_paused = true)]
async fn a_read_between_that_holds_a_held_order_with_less_reports_nothing_twice() {
    let rpc = Arc::new(ScriptedRpc::mainnet());
    capture_logs();
    let (client, mut rx) = with_a_held_order_and_a_read_between(&rpc, 30_000_000, 106).await;
    let submit_signature = tx_signature(&rpc.sent()[0]);
    landed(
        &rpc,
        "FILL",
        1_001,
        swap_logs(41, 0, 20_000_000, 56, 102, false),
    );
    page(&rpc, &[("FILL", 1_001), (&submit_signature, 1_000)]);

    // 7 s: the submit is applied. 10 s: the read between is settled.
    tokio::time::sleep(PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert_eq!(shape(&events), [("Accepted", vid(41))]);
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [canceled_report(
            41,
            Some("O-LATE"),
            "0.050000000",
            "0.020000000"
        )],
        "the fill, by the report at the submit's apply, and no other"
    );
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1, "one scan");
    assert_eq!(reads_of(&rpc, "FILL"), 1);
    let table = client.table();
    assert!(
        table.entries.is_empty() && table.canceled.is_empty(),
        "{table:?}"
    );
    assert_eq!(table.base[&0], (1_001, 106));

    // 15 s and 20 s: the reads from after the mass cancel agree.
    tokio::time::sleep(2 * PASS).await;
    let (reports, events) = drained_reports(&mut rx);
    assert!(
        events.is_empty() && reports.is_empty(),
        "{events:?} {reports:?}"
    );
    assert_eq!(rpc.calls(Method::GetSignaturesForAddress), 1);
    assert_eq!(reads_of(&rpc, "FILL"), 1);
    let table = client.table();
    assert!(table.entries.is_empty(), "{table:?}");
    assert_eq!(table.base[&0].1, 113);
    let fills = client
        .generate_fill_reports(fill_reports(None, None, None, None))
        .await
        .unwrap();
    assert!(fills.is_empty(), "{fills:?}");
    assert_eq!(errors_logged(), Vec::<String>::new());
}

// ── Client: modify as the venue's quote replace (spec §1.9 Replace) ──

/// A `ModifyOrder` of `cid` by `strategy_id()`.
fn modify(
    instrument_id: InstrumentId,
    cid: &str,
    venue_order_id: Option<VenueOrderId>,
    quantity: Option<&str>,
    price: Option<&str>,
) -> ModifyOrder {
    ModifyOrder::new(
        trader_id(),
        Some(exec_client_id()),
        strategy_id(),
        instrument_id,
        ClientOrderId::from(cid),
        venue_order_id,
        quantity.map(Quantity::from),
        price.map(Price::from),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn batch_modify(instrument_id: InstrumentId, modifies: Vec<ModifyOrder>) -> BatchModifyOrders {
    BatchModifyOrders::new(
        trader_id(),
        Some(exec_client_id()),
        strategy_id(),
        instrument_id,
        modifies,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

/// The `SpotQuotesReplace` of sent transaction `index`: its head, and each
/// quote's `(new_price, new_qty, old_id)`.
fn sent_replace(rpc: &ScriptedRpc, index: usize) -> (SpotQuotesReplaceData, Vec<(i64, i64, i64)>) {
    let data = sent_venue_data(rpc, index);
    let head: SpotQuotesReplaceData = bytemuck::pod_read_unaligned(&data[..16]);
    let quotes = data[16..]
        .chunks(24)
        .map(|q| {
            let q: QuoteOrder = bytemuck::pod_read_unaligned(q);
            (q.new_price, q.new_qty.value, q.old_id)
        })
        .collect();
    (head, quotes)
}

/// Tag 13 of our replace: the take-off of `order_id` on `side`, which left
/// `qty` of it.
fn take_off_report(order_id: i64, side: u8, qty: i64, seq_no: i64) -> SpotOrderCancelReport {
    SpotOrderCancelReport {
        side,
        seq_no,
        ..cancel_report(order_id, qty)
    }
}

/// Tag 10 of a replace's quote: our new order `order_id` on `side`, `qty` at
/// `price`.
fn quote_report(
    order_id: i64,
    side: u8,
    qty: i64,
    price: i64,
    seq_no: i64,
) -> SpotPlaceOrderReport {
    SpotPlaceOrderReport {
        ioc: 0,
        side,
        order_id,
        price,
        seq_no,
        ..place_report(qty)
    }
}

/// Tag 12 on `side`: `qty` of the quote before it rests.
fn rests_report(side: u8, qty: i64, seq_no: i64) -> SpotNewOrderReport {
    SpotNewOrderReport {
        side,
        seq_no,
        ..new_order_report(qty)
    }
}

/// Our replace of bid `old` by bid `new`, `qty` at `price`, which rests
/// whole: its take-off line left `left` of `old`. `seq_no` and the two
/// after it.
fn replace_logs(old: i64, left: i64, new: i64, qty: i64, price: i64, seq_no: i64) -> Vec<String> {
    program_data_lines(&[
        bytemuck::bytes_of(&take_off_report(old, 0, left, seq_no)),
        bytemuck::bytes_of(&quote_report(new, 0, qty, price, seq_no + 1)),
        bytemuck::bytes_of(&rests_report(0, qty, seq_no + 2)),
    ])
}

/// `(kind, client_order_id, venue_order_id, reason, causation_id)` of each
/// modify denial or rejection.
type ModifyOutcome = (
    &'static str,
    String,
    Option<VenueOrderId>,
    String,
    Option<UUID4>,
);

fn modify_outcomes(events: &[OrderEventAny]) -> Vec<ModifyOutcome> {
    events
        .iter()
        .map(|e| match e {
            OrderEventAny::ModifyDenied(r) => (
                "ModifyDenied",
                r.client_order_id.to_string(),
                r.venue_order_id,
                r.reason.to_string(),
                r.causation_id,
            ),
            OrderEventAny::ModifyRejected(r) => (
                "ModifyRejected",
                r.client_order_id.to_string(),
                r.venue_order_id,
                r.reason.to_string(),
                r.causation_id,
            ),
            other => panic!("expected a modify denial or rejection, got {other:?}"),
        })
        .collect()
}

/// `(client_order_id, venue_order_id, quantity, price, causation_id,
/// reconciliation)` of an `OrderUpdated`.
type UpdatedShown = (
    String,
    Option<VenueOrderId>,
    String,
    Option<String>,
    Option<UUID4>,
    bool,
);

fn updated(event: &OrderEventAny) -> UpdatedShown {
    let OrderEventAny::Updated(u) = event else {
        panic!("expected OrderUpdated, got {event:?}");
    };
    (
        u.client_order_id.to_string(),
        u.venue_order_id,
        u.quantity.to_string(),
        u.price.map(|p| p.to_string()),
        u.causation_id,
        u.reconciliation,
    )
}

/// Spec §1.9 Replace: a `modify_order` is one transaction of one
/// `SpotQuotesReplace` (34) of its entry: `bump` 0, `order_type` 0,
/// `bail_on_order_not_found` 1, the mask of one bid quote, at the new price
/// for the entry's `remaining`, naming the entry's order. Landed, the order
/// moves to the new venue order id by one `OrderUpdated` under the command's
/// id, at the price and of the quantity the lines carry; the new order is
/// the entry.
#[tokio::test]
async fn a_modify_is_one_quote_replace_and_its_order_moves_to_the_new_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    let command = modify(spot, "O-REST", None, None, Some("76.500000000"));
    let command_id = command.command_id;
    client.modify_order(command).unwrap();

    let events = settled(&client, &mut rx).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        updated(&events[0]),
        (
            "O-REST".to_string(),
            vid(800),
            "0.100000000".to_string(),
            Some("76.500000000".to_string()),
            Some(command_id),
            false
        )
    );
    let (head, quotes) = sent_replace(&rpc, 1);
    assert_eq!(
        (
            head.tag,
            head.bump,
            head.order_type,
            head.bail_on_order_not_found,
            head.mask.0,
            head.instr_id.0
        ),
        (34, 0, 0, 1, 1, 0)
    );
    assert_eq!(quotes, [(76_500_000_000, QTY_RAW, VID)]);
    assert_eq!(
        client.table().entries,
        BTreeMap::from([((0, 800), entry(0, 76_500_000_000, QTY_RAW, QTY_RAW))])
    );
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Replace: `batch_modify_orders` is one transaction, one quote
/// per member in member order (the ask first here: mask bit 4 set). The
/// venue's place groups come bids first; each member moves to the order of
/// its side, under its own command's id.
#[tokio::test]
async fn a_batch_modify_is_one_transaction_and_each_member_is_updated_under_its_command() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = program_data_lines(&[
        bytemuck::bytes_of(&take_off_report(701, 1, QTY_RAW, 20)),
        bytemuck::bytes_of(&take_off_report(700, 0, QTY_RAW, 21)),
        bytemuck::bytes_of(&quote_report(800, 0, QTY_RAW, 76_000_000_000, 22)),
        bytemuck::bytes_of(&rests_report(0, QTY_RAW, 23)),
        bytemuck::bytes_of(&quote_report(801, 1, QTY_RAW, 78_000_000_000, 24)),
        bytemuck::bytes_of(&rests_report(1, QTY_RAW, 25)),
    ]);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, _cache) = with_two_resting_orders(&rpc, scripts).await;
    let sell = modify(spot, "O-SELL", None, None, Some("78.000000000"));
    let buy = modify(spot, "O-BUY", None, None, Some("76.000000000"));
    let (sell_id, buy_id) = (sell.command_id, buy.command_id);
    client
        .batch_modify_orders(batch_modify(spot, vec![sell, buy]))
        .unwrap();

    let events = settled(&client, &mut rx).await;
    let shown: Vec<UpdatedShown> = events.iter().map(updated).collect();
    let bid = ("O-BUY", 800, "76.000000000", buy_id);
    let ask = ("O-SELL", 801, "78.000000000", sell_id);
    let want: Vec<UpdatedShown> = [bid, ask]
        .into_iter()
        .map(|(cid, order_id, px, cause)| {
            let px = Some(px.to_string());
            (
                cid.to_string(),
                vid(order_id),
                "0.100000000".to_string(),
                px,
                Some(cause),
                false,
            )
        })
        .collect();
    assert_eq!(shown, want);
    assert_eq!(rpc.sent().len(), 3, "one transaction for both orders");
    let (head, quotes) = sent_replace(&rpc, 2);
    assert_eq!(head.mask.0, 0x12, "two quotes, quote 0 an ask");
    assert_eq!(
        quotes,
        [
            (78_000_000_000, QTY_RAW, 701),
            (76_000_000_000, QTY_RAW, 700)
        ]
    );
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(keys, [800, 801]);
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Replace, a member's quote: a modify of the quantity sends the
/// new quantity less what the order filled (`ModifyOrder.quantity` is the
/// whole quantity), at the entry's price when the command names none. The
/// order's `OrderUpdated` and its entry hold the whole quantity, what filled
/// before included (spec §1.9 Table, an entry's `quantity`): its report
/// states that much filled.
#[tokio::test]
async fn a_quantity_modify_sends_the_quantity_less_what_the_order_filled() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // 700: 0.1, 0.04 filled, 0.06 remaining.
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let landed = replace_logs(700, 60_000_000, 800, 160_000_000, PX_RAW, 5_001);
    rpc.set_send_scripts(vec![SendScript::confirmed(905, landed)]);
    client
        .modify_order(modify(spot, "O-REST", vid(700), Some("0.200000000"), None))
        .unwrap();

    let events = settled(&client, &mut rx).await;
    let shown: Vec<UpdatedShown> = events.iter().map(updated).collect();
    assert_eq!(shown.len(), 1);
    assert_eq!(
        (shown[0].1, &shown[0].2[..], shown[0].3.as_deref()),
        (vid(800), "0.200000000", Some(PX))
    );
    let (_, quotes) = sent_replace(&rpc, 0);
    assert_eq!(quotes, [(PX_RAW, 160_000_000, 700)]);
    assert_eq!(
        client.table().entries[&(0, 800)],
        entry(0, PX_RAW, 200_000_000, 160_000_000)
    );
    let report = client
        .generate_order_status_report(&order_report(None, vid(800)))
        .await
        .expect("connected")
        .expect("a report");
    assert_eq!(
        report_shown(&report),
        (
            "0-800".to_string(),
            Some("O-REST".to_string()),
            OrderStatus::PartiallyFilled,
            "0.200000000".to_string(),
            "0.040000000".to_string()
        )
    );
}

/// Spec §1.9 Replace, the deny rows, each with no RPC call: one
/// `OrderModifyDenied` per member under its own command, naming its entry's
/// venue order id, else the command's. One member denied denies the batch,
/// the others `another member was denied`; a batch row gives every member
/// its own reason.
#[tokio::test]
async fn every_deny_row_refuses_the_whole_replace_with_no_rpc() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = with_two_resting_orders(&rpc, vec![]).await;
    // Cached open, no entry; the command names no venue order id.
    cache_open(&cache, &gtc("O-OFF", spot, OrderSide::Buy), 799);
    let calls = rpc.total_calls();
    let no = |detail: &str| format!("{DERIVERSE_NO_MODIFY}: {detail}");
    let px = Some("76.000000000");
    let buy = || modify(spot, "O-BUY", None, None, px);
    let sell = || modify(spot, "O-SELL", None, None, px);
    let other = no("another member was denied");
    let triggered = ModifyOrder {
        trigger_price: Some(Price::from("75.000000000")),
        ..buy()
    };
    let rows = vec![
        (
            vec![buy(), modify(perp_id(), "O-SELL", None, None, px)],
            vec![
                ("O-BUY", vid(700), no("members on two instruments")),
                ("O-SELL", vid(701), no("members on two instruments")),
            ],
        ),
        (
            (0..13).map(|_| buy()).collect(),
            vec![("O-BUY", vid(700), no("more than 12 members")); 13],
        ),
        (
            vec![buy(), modify(spot, "O-BUY", vid(700), None, px)],
            vec![("O-BUY", vid(700), no("two members naming one entry")); 2],
        ),
        (
            vec![triggered, sell()],
            vec![
                ("O-BUY", vid(700), no("trigger price")),
                ("O-SELL", vid(701), other.clone()),
            ],
        ),
        (
            vec![sell(), modify(spot, "O-OFF", None, None, px)],
            vec![
                ("O-SELL", vid(701), other.clone()),
                ("O-OFF", None, DERIVERSE_NOT_RESTING.to_string()),
            ],
        ),
        (
            vec![modify(spot, "O-GONE", None, None, px)],
            vec![("O-GONE", None, DERIVERSE_NOT_RESTING.to_string())],
        ),
        (
            vec![modify(spot, "O-BUY", None, Some("0.000000000"), None)],
            vec![(
                "O-BUY",
                vid(700),
                no("quantity at or below the filled quantity"),
            )],
        ),
    ];
    for (members, denied) in rows {
        let causes: Vec<Option<UUID4>> = members.iter().map(|m| Some(m.command_id)).collect();
        if let [single] = &members[..] {
            client.modify_order(single.clone()).unwrap();
        } else {
            client
                .batch_modify_orders(batch_modify(spot, members))
                .unwrap();
        }
        let want: Vec<ModifyOutcome> = denied
            .into_iter()
            .zip(causes)
            .map(|((cid, v, reason), cause)| ("ModifyDenied", cid.to_string(), v, reason, cause))
            .collect();
        assert_eq!(modify_outcomes(&drained_orders(&mut rx)), want);
    }
    assert_eq!(rpc.total_calls(), calls, "no RPC");
    assert_eq!((client.in_flight(), client.task_count()), (0, IDLE_TASKS));

    // The entry's instrument outside the directory: the table keeps its
    // entries across a reconnect whose directory no longer holds
    // instrument 0 (it holds instrument 1 alone).
    client.disconnect().await.unwrap();
    only_instrument_1(&rpc).await;
    client.connect().await.expect("reconnect");
    let calls = rpc.total_calls();
    let outside = buy();
    let cause = Some(outside.command_id);
    client.modify_order(outside).unwrap();
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [(
            "ModifyDenied",
            "O-BUY".to_string(),
            vid(700),
            no("instrument outside the directory"),
            cause
        )]
    );
    assert_eq!(rpc.total_calls(), calls, "no RPC");
}

/// The venue directory holds instrument 1 alone: instrument 0's account,
/// renumbered 1, over a third token; instrument 0 is no longer listed.
async fn only_instrument_1(rpc: &ScriptedRpc) {
    second_spot_instrument(rpc, 9).await;
    let mut instr1 = instr_snapshot_with_tob(1, 2);
    for (at, value) in [
        (offset_of!(InstrAccountHeader, instr_id), 1u32),
        (offset_of!(InstrAccountHeader, asset_token_id), 3),
    ] {
        instr1[at..at + 4].copy_from_slice(&value.to_le_bytes());
    }
    let at = offset_of!(InstrAccountHeader, asset_mint);
    instr1[at..at + 32].copy_from_slice(&[42u8; 32]);
    let instr1_account = Pubkey::new_from_array([41u8; 32]).to_string();
    rpc.set_program_accounts(DrvAccountType::Instr as u32, vec![(instr1_account, instr1)]);
    let dir = resolve_directory(rpc, &program_id(), PROGRAM_VERSION)
        .await
        .expect("directory");
    assert_eq!(dir.instruments.keys().collect::<Vec<_>>(), [&1]);
}

/// Spec §1.9 Replace, the deny rows: not connected; an entry whose order
/// the cache holds closed; a post-only member beside one that is not (one
/// order type per instruction).
#[tokio::test]
async fn a_replace_while_disconnected_of_a_closed_order_or_of_mixed_order_types_is_denied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let post = |id: &str, side| {
        let flags = Flags {
            post_only: true,
            ..NO_FLAGS
        };
        limit(id, spot, side, qty(), TimeInForce::Gtc, flags)
    };
    rpc.set_send_scripts(vec![
        SendScript::confirmed(TX_SLOT, resting_logs(700, 0, PX_RAW)),
        SendScript::confirmed(TX_SLOT, resting_logs(701, 1, PX_RAW)),
    ]);
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    submit_cached(&client, &mut rx, &cache, &post("O-POST", OrderSide::Buy)).await;
    submit_cached(
        &client,
        &mut rx,
        &cache,
        &gtc("O-PLAIN", spot, OrderSide::Sell),
    )
    .await;
    let calls = rpc.total_calls();
    let px = Some("76.000000000");
    let mixed = vec![
        modify(spot, "O-POST", None, None, px),
        modify(spot, "O-PLAIN", None, None, px),
    ];
    let causes: Vec<_> = mixed.iter().map(|m| Some(m.command_id)).collect();
    client
        .batch_modify_orders(batch_modify(spot, mixed))
        .unwrap();
    let one_type = format!("{DERIVERSE_NO_MODIFY}: one order type per replace");
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [
            (
                "ModifyDenied",
                "O-POST".to_string(),
                vid(700),
                one_type.clone(),
                causes[0]
            ),
            (
                "ModifyDenied",
                "O-PLAIN".to_string(),
                vid(701),
                one_type,
                causes[1]
            ),
        ]
    );
    // The cache holds O-PLAIN canceled; the table still holds its entry.
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::Canceled(OrderCanceled::new(
            trader_id(),
            strategy_id(),
            spot,
            ClientOrderId::from("O-PLAIN"),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            vid(701),
            Some(account_id()),
            None,
        )))
        .expect("canceled");
    let closed = modify(spot, "O-PLAIN", None, None, px);
    let cause = Some(closed.command_id);
    client.modify_order(closed).unwrap();
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [(
            "ModifyDenied",
            "O-PLAIN".to_string(),
            vid(701),
            DERIVERSE_NOT_RESTING.to_string(),
            cause
        )]
    );
    assert_eq!(rpc.total_calls(), calls, "no RPC");

    client.disconnect().await.unwrap();
    let disconnected = modify(spot, "O-POST", None, None, px);
    let cause = Some(disconnected.command_id);
    client.modify_order(disconnected).unwrap();
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [(
            "ModifyDenied",
            "O-POST".to_string(),
            vid(700),
            format!("{DERIVERSE_SUBMIT_ERROR}: not connected"),
            cause
        )]
    );
}

/// Spec §1.9 Replace: a post-only order's replace goes out with
/// `order_type` 3. The place line of a replace says 0 whatever was sent:
/// it is not read; the order rests at the place line's price.
#[tokio::test]
async fn a_post_only_order_is_replaced_with_order_type_3() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let flags = Flags {
        post_only: true,
        ..NO_FLAGS
    };
    let post = limit(
        "O-POST",
        spot,
        OrderSide::Buy,
        qty(),
        TimeInForce::Gtc,
        flags,
    );
    rpc.set_send_scripts(vec![
        SendScript::confirmed(TX_SLOT, resting_logs(700, 0, PX_RAW)),
        SendScript::confirmed(
            TX_SLOT + 1,
            replace_logs(700, QTY_RAW, 800, QTY_RAW, 76_710_000_000, 20),
        ),
    ]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit_cached(&client, &mut rx, &cache, &post).await;
    client
        .modify_order(modify(spot, "O-POST", None, None, Some("77.000000000")))
        .unwrap();
    let events = settled(&client, &mut rx).await;
    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(updated(&events[0]).3.as_deref(), Some("76.710000000"));
    let (head, quotes) = sent_replace(&rpc, 1);
    assert_eq!(head.order_type, 3);
    assert_eq!(quotes, [(77_000_000_000, QTY_RAW, 700)]);
}

/// Spec §1.9 Replace, `DERIVERSE_MODIFY_IN_FLIGHT`: a modify of an order
/// that is a member of an open replace is denied, with no RPC call, until
/// that replace's outcome (here 175 on chain, a poll later); after it, a
/// modify of the order is sent.
#[tokio::test(start_paused = true)]
async fn a_modify_of_an_order_whose_replace_is_open_is_denied_until_its_outcome() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let err = instruction_error(2, 175);
    let mut gone = SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(err.clone()));
    gone.status = Seq::of([None, Some(confirmed_status(TX_SLOT + 1, Some(err)))]);
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![gone]).await;
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    eventually(|| client.in_flight() == 1).await;
    let calls = rpc.calls(Method::GetLatestBlockhash);
    let second = modify(spot, "O-REST", None, None, Some("76.400000000"));
    let cause = Some(second.command_id);
    client.modify_order(second).unwrap();
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [(
            "ModifyDenied",
            "O-REST".to_string(),
            vid(VID),
            DERIVERSE_MODIFY_IN_FLIGHT.to_string(),
            cause
        )]
    );
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        calls,
        "nothing built"
    );

    let events = settled(&client, &mut rx).await;
    let rejected = modify_outcomes(&events);
    assert_eq!(
        (rejected.len(), &rejected[0].3[..]),
        (1, DERIVERSE_NOT_RESTING)
    );
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.300000000")))
        .unwrap();
    eventually(|| rpc.sent().len() == 3).await;
}

/// Spec §1.9 Replace, the outcome rows: every member is rejected under its
/// own command, naming its old order, and the table does not move: 175 and
/// 212 at preflight or on chain are `DERIVERSE_NOT_RESTING`; another
/// preflight refusal is the endpoint's reason; another error on chain is
/// `DERIVERSE_PROGRAM_ERROR: <e>`; a transaction that never lands is
/// `DERIVERSE_EXPIRED`.
#[tokio::test(start_paused = true)]
async fn a_failed_replace_rejects_every_member_under_its_command_and_moves_nothing() {
    let spot = spot_id().await;
    let verbatim = "Transaction simulation failed: custom program error: 0x84";
    let on_chain = instruction_error(2, 6_000);
    let refused = |code: u32, reason: &str| {
        Some(SendError::Definitive {
            reason: reason.to_string(),
            err: Some(instruction_error(2, code)),
        })
    };
    let landed_err = |code: u32| {
        SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(instruction_error(2, code)))
    };
    let cases = [
        (
            refused(175, "custom program error: 0xaf"),
            SendScript::default(),
            DERIVERSE_NOT_RESTING.to_string(),
        ),
        (
            refused(212, "custom program error: 0xd4"),
            SendScript::default(),
            DERIVERSE_NOT_RESTING.to_string(),
        ),
        (None, landed_err(175), DERIVERSE_NOT_RESTING.to_string()),
        (None, landed_err(212), DERIVERSE_NOT_RESTING.to_string()),
        (
            refused(132, verbatim),
            SendScript::default(),
            verbatim.to_string(),
        ),
        (
            None,
            SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(on_chain.clone())),
            format!("{DERIVERSE_PROGRAM_ERROR}: {on_chain}"),
        ),
        (None, SendScript::expires(), DERIVERSE_EXPIRED.to_string()),
    ];
    for (refusal, script, reason) in cases {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (client, mut rx, _cache) = with_two_resting_orders(&rpc, vec![script]).await;
        if let Some(e) = refusal {
            rpc.push_send(Err(e));
        }
        let buy = modify(spot, "O-BUY", None, None, Some("76.000000000"));
        let sell = modify(spot, "O-SELL", None, None, Some("78.000000000"));
        let causes = [Some(buy.command_id), Some(sell.command_id)];
        client
            .batch_modify_orders(batch_modify(spot, vec![buy, sell]))
            .unwrap();
        let events = settled(&client, &mut rx).await;
        assert_eq!(
            modify_outcomes(&events),
            [
                (
                    "ModifyRejected",
                    "O-BUY".to_string(),
                    vid(700),
                    reason.clone(),
                    causes[0]
                ),
                (
                    "ModifyRejected",
                    "O-SELL".to_string(),
                    vid(701),
                    reason.clone(),
                    causes[1]
                ),
            ],
            "{reason}"
        );
        assert_eq!(rpc.calls(Method::ResendTransaction), 0, "{reason}");
        let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
        assert_eq!(keys, [700, 701], "{reason}");
        assert_eq!(client.in_flight(), 0, "{reason}");
    }
}

/// Spec §1.9 Replace, the pre-send row: a blockhash error rejects every
/// member with `DERIVERSE_SUBMIT_ERROR: <e>`; nothing is sent, no ledger
/// entry.
#[tokio::test]
async fn a_replace_that_cannot_be_signed_is_rejected_and_nothing_is_sent() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![]).await;
    rpc.fail_blockhash();
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    let rejected = modify_outcomes(&settled(&client, &mut rx).await);
    assert_eq!(rejected.len(), 1);
    assert!(
        rejected[0]
            .3
            .starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: ")),
        "{rejected:?}"
    );
    assert_eq!(rpc.calls(Method::SendTransaction), 1, "the order's only");
    assert_eq!(client.in_flight(), 0);
    assert_eq!(client.table().entries, the_resting_entry());
}

/// Spec §1.9 Apply, the take-off wait, for a replace's poll: its take-off
/// line left 0.05 of 700 where the table holds 0.06 (a fill of 0.01 landed
/// first). The replace is not applied at its poll's hand-over; the fill's
/// hint applies the fill as the order's maker `OrderFilled`; the next
/// hand-over applies the replace: `OrderUpdated`, no report. The new order
/// is the 0.06 sent: the order grows by the fill (0.11).
#[tokio::test(start_paused = true)]
async fn a_replace_whose_take_off_left_less_waits_for_the_fill_its_hint_names() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let fill = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FILL", 905, fill.clone());
    let landed = replace_logs(700, 50_000_000, 800, 60_000_000, 76_500_000_000, 5_004);
    rpc.set_send_scripts(vec![SendScript::confirmed(907, landed)]);
    capture_logs();
    client
        .modify_order(modify(spot, "O-REST", vid(700), None, Some("76.500000000")))
        .unwrap();
    eventually(|| rpc.calls(Method::GetTransaction) == 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );
    assert_eq!(client.in_flight(), 1, "not applied yet");

    assert!(feed.notify("FILL", 905, fill));
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        shape(&orders),
        [("Filled", vid(700)), ("Updated", vid(800))]
    );
    assert_eq!(updated(&orders[1]).2, "0.110000000");
    assert_eq!(take_off_waits().len(), 2);
}

/// The same with no fill arriving: the replace is applied at the last
/// hand-over as it is. The old order's report, `PARTIALLY_FILLED` with what
/// its line left, comes before the `OrderUpdated`: the node books the gap
/// as a fill of the old order, then moves the order.
#[tokio::test(start_paused = true)]
async fn a_replace_whose_take_off_left_less_reports_the_gap_at_its_last_hand_over() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let landed = replace_logs(700, 50_000_000, 800, 60_000_000, 76_500_000_000, 5_004);
    rpc.set_send_scripts(vec![SendScript::confirmed(907, landed)]);
    capture_logs();
    // Confirmed at the first poll, one poll interval after the send.
    let confirmed = tokio::time::Instant::now() + hand_over_pause();
    client
        .modify_order(modify(spot, "O-REST", vid(700), None, Some("76.500000000")))
        .unwrap();
    let last = confirmed + hand_over_pause() * (HINT_ATTEMPTS - 1);
    tokio::time::sleep_until(last - A_LITTLE).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );
    assert_eq!(client.in_flight(), 1, "not applied yet");
    tokio::time::sleep_until(last + A_LITTLE).await;
    let waits = take_off_waits();
    assert_eq!(waits.len(), HINT_ATTEMPTS as usize, "{waits:?}");
    eventually(|| client.in_flight() == 0 && client.task_count() == IDLE_TASKS).await;
    let events = drain(&mut rx);
    let order: Vec<String> = events
        .iter()
        .filter_map(|e| match e {
            ExecutionEvent::Report(
                ExecutionReport::Order(r) | ExecutionReport::OrderWithFills(r, _),
            ) => {
                let (v, c, s, q, f) = report_shown(r);
                Some(format!("report {v} {c:?} {s:?} {q} {f}"))
            }
            ExecutionEvent::Order(OrderEventAny::Updated(u)) => {
                let v = u.venue_order_id.map(|v| v.to_string()).unwrap_or_default();
                Some(format!("updated {v} {}", u.quantity))
            }
            ExecutionEvent::Order(o) => Some(format!("{o:?}")),
            _ => None,
        })
        .collect();
    assert_eq!(
        order,
        [
            "report 0-700 Some(\"O-REST\") PartiallyFilled 0.100000000 0.050000000".to_string(),
            "updated 0-800 0.110000000".to_string(),
        ]
    );
}

/// Spec §1.9 Hint, open placement: a fill of the new order, hinted while
/// the replace's poll has not seen it land, names no entry on an
/// instrument with an open placement: kept, and handed over after the
/// replace's outcome: the `OrderUpdated`, then the new order's maker
/// `OrderFilled` with its trade id and rebate.
#[tokio::test(start_paused = true)]
async fn a_fill_of_the_new_order_hinted_before_the_replace_is_applied_follows_its_update() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let mut late = SendScript::confirmed(
        907,
        replace_logs(700, 60_000_000, 800, 60_000_000, PX_RAW, 5_001),
    );
    late.status = Seq::of([None, None, None, Some(confirmed_status(907, None))]);
    rpc.set_send_scripts(vec![late]);
    client
        .modify_order(modify(spot, "O-REST", vid(700), None, Some(PX)))
        .unwrap();
    eventually(|| rpc.sent().len() == 1 && rpc.status_calls(&tx_signature(&rpc.sent()[0])) == 1)
        .await;
    let fill = swap_logs(800, 0, 10_000_000, 56, 5_004, false);
    landed(&rpc, "FILL", 908, fill.clone());
    capture_logs();
    assert!(feed.notify("FILL", 908, fill));
    eventually(|| {
        captured_logs()
            .iter()
            .any(|(_, msg)| msg.contains("hinted tx FILL") && msg.contains("kept"))
    })
    .await;
    assert_eq!(client.in_flight(), 1, "kept before the replace's outcome");
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    assert_eq!(reads_of(&rpc, "FILL"), 0, "taken from its notification");
    let orders = drained_orders(&mut rx);
    assert_eq!(
        shape(&orders),
        [("Updated", vid(800)), ("Filled", vid(800))]
    );
    assert_eq!(
        fills_shown(&orders),
        [maker_usdc(
            "0-5005-M",
            "0.010000000",
            PX,
            "-0.00005600 USDC"
        )]
    );
    assert_eq!(client.table().entries[&(0, 800)].remaining, 50_000_000);
}

/// Spec §1.9 Scan: a read taken after a replace landed, while its poll has
/// not seen it, differs from the table; the scan applies the replace as
/// its ledger entry's role (`OrderUpdated`), and the read settles equal.
/// The poll's later outcome applies nothing again.
#[tokio::test(start_paused = true)]
async fn the_scan_applies_a_replace_before_its_poll_and_its_events_come_once() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let mut late = SendScript::confirmed(
        905,
        replace_logs(700, 60_000_000, 800, 60_000_000, PX_RAW, 5_001),
    );
    let mut status = vec![None; 40];
    status.push(Some(confirmed_status(905, None)));
    late.status = Seq::of(status);
    rpc.set_send_scripts(vec![late]);
    capture_logs();
    client
        .modify_order(modify(spot, "O-REST", vid(700), None, Some(PX)))
        .unwrap();
    eventually(|| rpc.sent().len() == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    page(&rpc, &[(&signature, 905)]);
    script_order_state(&rpc, &primary, 910, 5_004, &[(800, 0, 60_000_000, PX_RAW)]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Updated", vid(800))]);
    assert_eq!(scan_applies().len(), 1);
    assert_eq!(client.table().base[&0], (910, 5_004));
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(client.in_flight(), 0, "terminal");
    assert!(drained_orders(&mut rx).is_empty(), "once");
}

/// Spec §1.9 Re-base, the deferral: two reads taken after a replace landed
/// and before it is applied, with no scan to apply it. The old entry stays
/// with no error, the new order is left out (an open placement), and the
/// read is neither dropped nor marked; once the poll applies the replace,
/// the next read settles equal.
#[tokio::test(start_paused = true)]
async fn reads_between_a_replace_landing_and_its_apply_keep_the_old_entry_with_no_error() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let mut late = SendScript::confirmed(
        905,
        replace_logs(700, 60_000_000, 800, 60_000_000, PX_RAW, 5_001),
    );
    let mut status = vec![None; 30];
    status.push(Some(confirmed_status(905, None)));
    late.status = Seq::of(status);
    rpc.set_send_scripts(vec![late]);
    capture_logs();
    client
        .modify_order(modify(spot, "O-REST", vid(700), None, Some(PX)))
        .unwrap();
    script_order_state(&rpc, &primary, 910, 5_004, &[(800, 0, 60_000_000, PX_RAW)]);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert!(drained_orders(&mut rx).is_empty());
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(
        keys,
        [700],
        "the old entry stays; the new order is left out"
    );
    assert_eq!(client.table().base[&0], (910, 5_004));
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());
    assert_eq!(drops_holding("0-700"), Vec::<String>::new());

    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(shape(&drained_orders(&mut rx)), [("Updated", vid(800))]);
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(keys, [800]);
    assert!(client.table().base[&0].0 > 910, "a later read settled");
    assert!(captured_logs().iter().all(|(l, _)| *l != log::Level::Error));
}

/// Spec §1.9 Cancel, the entry lookup: a cancel whose venue order id is the
/// order's old one, after a replace moved it, finds the entry by its client
/// order id, and cancels the new order.
#[tokio::test]
async fn a_cancel_with_the_venue_order_id_before_a_replace_finds_the_new_entry() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let cancel_800 = program_data_lines(&[bytemuck::bytes_of(&cancel_report(800, QTY_RAW))]);
    let scripts = vec![
        SendScript::confirmed(
            TX_SLOT + 1,
            replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20),
        ),
        SendScript::confirmed(TX_SLOT + 2, cancel_800),
    ];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Updated", vid(800))]
    );
    // The cache was not told: the command and the cached order name 700.
    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", vid(800))]
    );
    let data: SpotOrderCancelData = bytemuck::pod_read_unaligned(&sent_venue_data(&rpc, 2));
    assert_eq!(data.order_id, 800);
}

/// Spec §1.9 Cancel, the target of a mass cancel that a replace moved: a
/// mass cancel sent while a replace of its target is in flight, landing
/// after it, takes the new order. Applied after the replace, its line
/// cancels the new entry; applied before it, the new order is held and the
/// replace's apply cancels it. Either way: `OrderUpdated`, `OrderCanceled`,
/// and no `OrderCancelRejected` for want of a report.
#[tokio::test(start_paused = true)]
async fn a_mass_cancel_landing_after_a_replace_cancels_the_new_order_and_rejects_nothing() {
    let spot = spot_id().await;
    let head = SpotPlaceMassCancelReport {
        tag: log_type::SPOT_PLACE_MASS_CANCEL,
        client_id: ClientId(65),
        seq_no: 30,
        ..Default::default()
    };
    let line = SpotMassCancelReport {
        tag: log_type::SPOT_MASS_CANCEL,
        order_id: 800,
        qty: QTY_RAW,
        seq_no: 31,
        ..Default::default()
    };
    let mass = program_data_lines(&[bytemuck::bytes_of(&head), bytemuck::bytes_of(&line)]);
    let replaced = replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20);
    // Confirmed at the first poll, 0.5 s after the send.
    let early = |slot| SendScript::confirmed(slot, vec![]);
    // Confirmed at the third poll, 1.5 s after the send.
    let late = |slot| {
        let mut s = SendScript::confirmed(slot, vec![]);
        s.status = Seq::of([None, None, Some(confirmed_status(slot, None))]);
        s
    };
    for replace_first in [true, false] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (mut r, mut m) = if replace_first {
            (early(TX_SLOT + 1), late(TX_SLOT + 2))
        } else {
            (late(TX_SLOT + 1), early(TX_SLOT + 2))
        };
        r.transaction = Seq::of([Some((TX_SLOT + 1, None, replaced.clone(), Some(1)))]);
        m.transaction = Seq::of([Some((TX_SLOT + 2, None, mass.clone(), Some(1)))]);
        let (client, mut rx, _cache) = with_resting_order(&rpc, vec![r, m]).await;
        capture_logs();
        client
            .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
            .unwrap();
        eventually(|| rpc.sent().len() == 2).await;
        client.cancel_all_orders(cancel_all(spot, None)).unwrap();
        let events = settled(&client, &mut rx).await;
        assert_eq!(
            shape(&events),
            [("Updated", vid(800)), ("Canceled", vid(800))],
            "replace first {replace_first}"
        );
        assert!(client.table().entries.is_empty());
        assert_eq!(client.in_flight(), 0);
    }
}

/// Spec Invariant 17: a replace's retained ledger entry is re-polled at the
/// next `connect`, holding no order of the cache, and resolves by its rows.
/// The order the cache holds pending its update, found on chain at
/// `connect` (no submit entry names it), is named by that entry: no warning
/// of an order in flight with no ledger entry.
#[tokio::test(start_paused = true)]
async fn reconnect_repolls_a_retained_replace_and_warns_of_no_member() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    let mut script = SendScript::confirmed(
        905,
        replace_logs(700, 60_000_000, 800, 60_000_000, 76_500_000_000, 5_001),
    );
    script.status = Seq::of([None, Some(confirmed_status(905, None))]);
    rpc.set_send_scripts(vec![script]);
    client
        .modify_order(modify(spot, "O-REST", vid(700), None, Some("76.500000000")))
        .unwrap();
    eventually(|| rpc.sent().len() == 1 && rpc.status_calls(&tx_signature(&rpc.sent()[0])) == 1)
        .await;
    client.disconnect().await.unwrap();
    assert_eq!(client.in_flight(), 1, "retained across the teardown");
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::PendingUpdate(OrderPendingUpdate::new(
            trader_id(),
            strategy_id(),
            spot,
            ClientOrderId::from("O-REST"),
            Some(account_id()),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            vid(700),
        )))
        .expect("pending update");
    capture_logs();
    client.connect().await.expect("reconnect");
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Updated", vid(800))]
    );
    assert_eq!(
        rpc.calls(Method::SendTransaction),
        1,
        "re-polled, never re-sent"
    );
    let warned = captured_logs()
        .into_iter()
        .filter(|(_, msg)| msg.contains("[log:in-flight-no-ledger-entry]"))
        .count();
    assert_eq!(warned, 0);
}

/// Spec Invariant 17, the warning of an order in flight with no ledger
/// entry: an order found on chain at `connect` (no submit entry names it)
/// that the cache holds pending its cancel, whose cancel's entry is
/// retained and re-polled at the next `connect`, is named by that entry: no
/// warning.
#[tokio::test(start_paused = true)]
async fn reconnect_warns_of_no_order_pending_a_cancel_of_the_ledger() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    let mut script = cancel_script();
    script.status = Seq::of([None, Some(confirmed_status(TX_SLOT, None))]);
    rpc.set_send_scripts(vec![script]);
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    eventually(|| rpc.sent().len() == 1 && rpc.status_calls(&tx_signature(&rpc.sent()[0])) == 1)
        .await;
    client.disconnect().await.unwrap();
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::PendingCancel(OrderPendingCancel::new(
            trader_id(),
            strategy_id(),
            spot,
            ClientOrderId::from("O-REST"),
            Some(account_id()),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            vid(700),
        )))
        .expect("pending cancel");
    capture_logs();
    client.connect().await.expect("reconnect");
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", vid(700))]
    );
    let warned = captured_logs()
        .into_iter()
        .filter(|(_, msg)| msg.contains("[log:in-flight-no-ledger-entry]"))
        .count();
    assert_eq!(warned, 0);
}

/// The same, the cancel landed: its entry is kept, marked terminal
/// (Invariant 11), and still names the order: no warning.
#[tokio::test(start_paused = true)]
async fn reconnect_warns_of_no_order_a_terminal_cancel_of_the_ledger_names() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    rpc.set_send_scripts(vec![cancel_script()]);
    client
        .cancel_order(cancel(spot, "O-REST", vid(700)))
        .unwrap();
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", vid(700))]
    );
    client.disconnect().await.unwrap();
    // The node has not applied the `OrderCanceled`.
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::PendingCancel(OrderPendingCancel::new(
            trader_id(),
            strategy_id(),
            spot,
            ClientOrderId::from("O-REST"),
            Some(account_id()),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            vid(700),
        )))
        .expect("pending cancel");
    capture_logs();
    client.connect().await.expect("reconnect");
    settled(&client, &mut rx).await;
    let warned = captured_logs()
        .into_iter()
        .filter(|(_, msg)| msg.contains("[log:in-flight-no-ledger-entry]"))
        .count();
    assert_eq!(warned, 0);
}

// ── Client: an unsent replace and its orders (spec §1.9 Unsent, Replace) ──

/// Spec §1.9 Replace, row 6: a command that passes the deny rows is unsent
/// from the step that checks them. A second
/// modify of the same order, issued before the first replace's task has
/// run (no await between the two), is denied `DERIVERSE_MODIFY_IN_FLIGHT`,
/// and the other member of its batch `another member was denied`: one
/// transaction is sent.
#[tokio::test]
async fn a_second_modify_before_the_first_replace_is_recorded_is_denied_in_flight() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = replace_logs(700, QTY_RAW, 800, QTY_RAW, 76_000_000_000, 20);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, _cache) = with_two_resting_orders(&rpc, scripts).await;
    let first = modify(spot, "O-BUY", None, None, Some("76.000000000"));
    let buy = modify(spot, "O-BUY", None, None, Some("75.900000000"));
    let sell = modify(spot, "O-SELL", None, None, Some("78.000000000"));
    let causes = [Some(buy.command_id), Some(sell.command_id)];
    client.modify_order(first).unwrap();
    client
        .batch_modify_orders(batch_modify(spot, vec![buy, sell]))
        .unwrap();
    let other = format!("{DERIVERSE_NO_MODIFY}: another member was denied");
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [
            (
                "ModifyDenied",
                "O-BUY".to_string(),
                vid(700),
                DERIVERSE_MODIFY_IN_FLIGHT.to_string(),
                causes[0]
            ),
            (
                "ModifyDenied",
                "O-SELL".to_string(),
                vid(701),
                other,
                causes[1]
            ),
        ]
    );
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Updated", vid(800))]
    );
    assert_eq!(rpc.sent().len(), 3, "one replace sent");
}

/// Spec §1.9 Unsent: a replace is unsent no more once it fails before
/// its ledger entry: refused at the ledger (a transaction identical to one
/// it holds) and at the blockhash read. The next modify of the order is
/// sent each time, never denied in flight.
#[tokio::test]
async fn a_replace_that_fails_before_its_ledger_entry_releases_its_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20);
    let scripts = vec![
        SendScript::default(),
        SendScript::confirmed(TX_SLOT + 1, landed),
    ];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    let verbatim = "Transaction simulation failed: custom program error: 0x84";
    rpc.push_send(Err(SendError::Definitive {
        reason: verbatim.to_string(),
        err: Some(instruction_error(2, 132)),
    }));
    let reason_of = |events: &[OrderEventAny]| {
        let outcomes = modify_outcomes(events);
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        outcomes[0].3.clone()
    };
    // Refused at preflight: a ledger entry, terminal.
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.400000000")))
        .unwrap();
    assert_eq!(reason_of(&settled(&client, &mut rx).await), verbatim);
    // The same transaction again: refused at the ledger, nothing sent.
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.400000000")))
        .unwrap();
    let identical = reason_of(&settled(&client, &mut rx).await);
    assert!(identical.contains("identical"), "{identical}");
    // A blockhash error.
    rpc.fail_blockhash();
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.300000000")))
        .unwrap();
    let blockhash = reason_of(&settled(&client, &mut rx).await);
    assert!(
        blockhash.starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: ")),
        "{blockhash}"
    );
    rpc.restore_blockhash();
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Updated", vid(800))]
    );
    assert_eq!(
        rpc.sent().len(),
        3,
        "the order's, the refused one's, the last"
    );
}

/// Spec §1.9 Unsent: a disconnect right after the command aborts the
/// replace's task before it runs, and rejects the replace. After the next
/// `connect` a modify of the order is sent.
#[tokio::test]
async fn a_replace_unsent_at_the_session_s_end_is_rejected_and_releases_its_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (mut client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.400000000")))
        .unwrap();
    client.disconnect().await.unwrap();
    // The runtime drops the aborted task's future when it next runs.
    tokio::task::yield_now().await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        blockhashes,
        "never ran"
    );
    let outcomes = modify_outcomes(&drained_orders(&mut rx));
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    let (kind, order, venue, reason, _) = &outcomes[0];
    assert_eq!((*kind, order.as_str()), ("ModifyRejected", "O-REST"));
    assert_eq!((*venue, reason.as_str()), (vid(VID), SESSION_ENDED));
    assert_eq!(client.in_flight(), 0);

    client.connect().await.expect("reconnect");
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Updated", vid(800))]
    );
}

// ── Client: more of the replace's rows (spec §1.9 Replace, Apply) ──

/// Spec Invariant 17, the warning's positive control: an order the cache
/// holds in flight that no ledger entry names (found on chain at `connect`,
/// pending a cancel this process never sent) gives exactly one warning.
#[tokio::test]
async fn reconnect_warns_once_of_an_order_in_flight_no_ledger_entry_names() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, _rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    client.disconnect().await.unwrap();
    cache
        .borrow_mut()
        .update_order(&OrderEventAny::PendingCancel(OrderPendingCancel::new(
            trader_id(),
            strategy_id(),
            spot,
            ClientOrderId::from("O-REST"),
            Some(account_id()),
            UUID4::new(),
            UnixNanos::default(),
            UnixNanos::default(),
            false,
            vid(700),
        )))
        .expect("pending cancel");
    capture_logs();
    client.connect().await.expect("reconnect");
    let warned: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(_, msg)| msg.contains("[log:in-flight-no-ledger-entry]"))
        .map(|(_, msg)| msg)
        .collect();
    assert_eq!(warned.len(), 1, "{warned:?}");
    assert!(warned[0].contains("O-REST"), "{warned:?}");
}

/// Spec §1.9 Replace, the transport-failure row: a replace whose send
/// fails in transport is retained, with no event; its poll finds it
/// landed, and the member's `OrderUpdated` follows.
#[tokio::test(start_paused = true)]
async fn a_replace_whose_send_fails_in_transport_lands_on_its_poll() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut landed = SendScript::confirmed(
        TX_SLOT + 1,
        replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20),
    );
    landed.status = Seq::of([None, None, Some(confirmed_status(TX_SLOT + 1, None))]);
    let (client, mut rx, _cache) = with_resting_order(&rpc, vec![landed]).await;
    rpc.push_send(Err(SendError::Transport("operation timed out".to_string())));
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    eventually(|| rpc.sent().len() == 2 && rpc.status_calls(&tx_signature(&rpc.sent()[1])) == 1)
        .await;
    assert!(drained_orders(&mut rx).is_empty(), "no event while unknown");
    assert_eq!(client.in_flight(), 1, "retained");
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Updated", vid(800))]
    );
    assert_eq!(client.in_flight(), 0);
}

/// Spec §1.9 Apply, the replace's anomaly row with null logs: no line is
/// read. No member event, one error naming the transaction, the ledger
/// entry retained and the table unchanged.
#[tokio::test]
async fn a_replace_that_lands_with_null_logs_is_retained_with_no_event() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, vec![])];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    capture_logs();
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    let events = settled(&client, &mut rx).await;
    assert!(events.is_empty(), "{events:?}");
    let signature = tx_signature(&rpc.sent()[1]);
    assert_eq!(errors_holding(&signature).len(), 1);
    assert_eq!(client.in_flight(), 1, "retained");
    assert_eq!(client.table().entries, the_resting_entry());
}

/// Spec §1.9 Cancel, beside a replace: a `cancel_order` sent while the
/// order's replace is open names the old order; the replace lands first,
/// and the venue refuses the cancel (175): `OrderCancelRejected(
/// DERIVERSE_NOT_RESTING)`, while the order rests under its new venue
/// order id. The table holds the new entry, and the next `cancel_order`
/// cancels it.
#[tokio::test(start_paused = true)]
async fn a_cancel_sent_while_a_replace_is_open_is_refused_and_the_next_one_cancels() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut replace = SendScript::confirmed(
        TX_SLOT + 1,
        replace_logs(VID, QTY_RAW, 800, QTY_RAW, 76_500_000_000, 20),
    );
    replace.status = Seq::of([None, Some(confirmed_status(TX_SLOT + 1, None))]);
    let cancel_800 = program_data_lines(&[bytemuck::bytes_of(&SpotOrderCancelReport {
        seq_no: 30,
        ..cancel_report(800, QTY_RAW)
    })]);
    let scripts = vec![
        replace,
        SendScript::confirmed_err(TX_SLOT + 2, vec![], Some(instruction_error(2, 175))),
        SendScript::confirmed(TX_SLOT + 3, cancel_800),
    ];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("76.500000000")))
        .unwrap();
    eventually(|| rpc.sent().len() == 2).await;
    rpc.push_send(Err(simulated(175)));
    let command = cancel(spot, "O-REST", vid(VID));
    let command_id = command.command_id;
    client.cancel_order(command).unwrap();
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [("CancelRejected", vid(VID)), ("Updated", vid(800))]
    );
    assert_eq!(
        cancel_rejected(&events[..1], "O-REST", VID),
        (DERIVERSE_NOT_RESTING.to_string(), Some(command_id))
    );
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(keys, [800]);

    client
        .cancel_order(cancel(spot, "O-REST", vid(VID)))
        .unwrap();
    assert_eq!(
        shape(&settled(&client, &mut rx).await),
        [("Canceled", vid(800))]
    );
    assert!(client.table().entries.is_empty());
}

/// Spec §1.9 Apply, a member whose quote crosses and fills whole: its
/// `OrderUpdated`, then its taker `OrderFilled` under the new venue order
/// id with its group's fee; no entry.
#[tokio::test]
async fn a_member_whose_quote_crosses_is_updated_then_filled_as_taker() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let fee = SpotFeesReport {
        seq_no: 23,
        ..fees_report(104)
    };
    let landed = program_data_lines(&[
        bytemuck::bytes_of(&take_off_report(VID, 0, QTY_RAW, 20)),
        bytemuck::bytes_of(&quote_report(800, 0, QTY_RAW, 77_000_000_000, 21)),
        bytemuck::bytes_of(&fill_report(QTY_RAW, 22)),
        bytemuck::bytes_of(&fee),
    ]);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, _cache) = with_resting_order(&rpc, scripts).await;
    client
        .modify_order(modify(spot, "O-REST", None, None, Some("77.000000000")))
        .unwrap();
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        shape(&events),
        [("Updated", vid(800)), ("Filled", vid(800))]
    );
    assert_eq!(
        fills_shown(&events),
        [taker_usdc("0-22", "0.100000000", PX, "0.00010400 USDC")]
    );
    let OrderEventAny::Filled(f) = &events[1] else {
        unreachable!()
    };
    assert_eq!(
        (f.client_order_id, f.order_side),
        (ClientOrderId::from("O-REST"), OrderSide::Buy)
    );
    assert!(client.table().entries.is_empty());
}

/// Spec §1.9 Replace, the deny rows: the quantity row with a filled order
/// (the new whole quantity at or below what filled), and the not-connected
/// row for `batch_modify_orders`.
#[tokio::test]
async fn a_quantity_at_or_below_the_filled_one_and_a_batch_while_disconnected_are_denied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    // 700: 0.1, 0.04 filled.
    let (mut client, mut rx, _cache) = with_a_cached_order_on_chain(&rpc).await;
    let calls = rpc.total_calls();
    let at_filled = format!("{DERIVERSE_NO_MODIFY}: quantity at or below the filled quantity");
    for qty in ["0.040000000", "0.030000000"] {
        let command = modify(spot, "O-REST", vid(700), Some(qty), None);
        let cause = Some(command.command_id);
        client.modify_order(command).unwrap();
        assert_eq!(
            modify_outcomes(&drained_orders(&mut rx)),
            [(
                "ModifyDenied",
                "O-REST".to_string(),
                vid(700),
                at_filled.clone(),
                cause
            )],
            "{qty}"
        );
    }
    assert_eq!(rpc.total_calls(), calls, "no RPC");

    client.disconnect().await.unwrap();
    let members = vec![
        modify(spot, "O-REST", vid(700), None, Some(PX)),
        modify(spot, "O-GONE", None, None, Some(PX)),
    ];
    let causes: Vec<_> = members.iter().map(|m| Some(m.command_id)).collect();
    client
        .batch_modify_orders(batch_modify(spot, members))
        .unwrap();
    let not_connected = format!("{DERIVERSE_SUBMIT_ERROR}: not connected");
    assert_eq!(
        modify_outcomes(&drained_orders(&mut rx)),
        [
            (
                "ModifyDenied",
                "O-REST".to_string(),
                vid(700),
                not_connected.clone(),
                causes[0]
            ),
            (
                "ModifyDenied",
                "O-GONE".to_string(),
                None,
                not_connected,
                causes[1]
            ),
        ]
    );
}

// ── Client: a mass replace (spec §1.9 Mass replace) ──

/// 0.02, raw: each ladder order's quantity.
const LADDER_QTY_RAW: i64 = 20_000_000;

/// A preflight refusal of quotes that cross (323).
const CROSSED: &str = "Transaction simulation failed: custom program error: 0x143";

fn crossed_refusal() -> SendError {
    SendError::Definitive {
        reason: CROSSED.to_string(),
        err: Some(instruction_error(2, 323)),
    }
}

/// A post-only GTC limit order of 0.02 at `px`.
fn ladder_order(id: &str, spot: InstrumentId, side: OrderSide, px: &str) -> OrderAny {
    let post_only = Flags {
        post_only: true,
        ..NO_FLAGS
    };
    limit_at(
        id,
        spot,
        side,
        Quantity::from("0.020000000"),
        Price::from(px),
        TimeInForce::Gtc,
        post_only,
    )
}

/// Ask A1 55.665, bid B1 54.555, ask A2 55.775, bid B2 54.445, their ids
/// `{prefix}-A1` and so on: quote order B1, B2, A1, A2.
fn interleaved_ladder(prefix: &str, spot: InstrumentId) -> [OrderAny; 4] {
    [
        ladder_order(&format!("{prefix}-A1"), spot, OrderSide::Sell, "55.665"),
        ladder_order(&format!("{prefix}-B1"), spot, OrderSide::Buy, "54.555"),
        ladder_order(&format!("{prefix}-A2"), spot, OrderSide::Sell, "55.775"),
        ladder_order(&format!("{prefix}-B2"), spot, OrderSide::Buy, "54.445"),
    ]
}

/// The params of a mass replace.
fn mass_params() -> Option<Params> {
    let params = serde_json::json!({"deriverse_mass_replace": true});
    Some(serde_json::from_value(params).expect("params"))
}

/// The params of a mass replace that takes off `take_off` alone.
fn take_off_params(take_off: serde_json::Value) -> Option<Params> {
    let params =
        serde_json::json!({"deriverse_mass_replace": true, "deriverse_take_off": take_off});
    Some(serde_json::from_value(params).expect("params"))
}

/// Cache `orders`, then submit them as one list with `params`.
fn submit_list(
    client: &DeriverseExecutionClient,
    cache: &Rc<RefCell<Cache>>,
    orders: &[OrderAny],
    params: Option<Params>,
) {
    for order in orders {
        cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(exec_client_id()), false)
            .expect("cache order");
    }
    let list = OrderList::new(
        OrderListId::from("OL-1"),
        orders[0].instrument_id(),
        strategy_id(),
        orders.iter().map(Order::client_order_id).collect(),
        UnixNanos::default(),
    );
    client
        .submit_order_list(SubmitOrderList::new(
            trader_id(),
            Some(exec_client_id()),
            strategy_id(),
            list,
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            params,
            UUID4::new(),
            UnixNanos::default(),
            None,
        ))
        .expect("submit_order_list is Ok");
}

/// The `SpotQuotesReplaceV2` of sent transaction `index`: its head, and each
/// quote's `(side, price, quantity)`, raw: the packed values times their
/// ticks.
fn sent_mass_replace(
    rpc: &ScriptedRpc,
    index: usize,
) -> (SpotQuotesReplaceDataV2, Vec<(u8, i64, i64)>) {
    let data = sent_venue_data(rpc, index);
    let head: SpotQuotesReplaceDataV2 = bytemuck::pod_read_unaligned(&data[..32]);
    assert_eq!(data.len(), 32 + 8 * usize::from(head.quotes_amount));
    let quotes = head
        .quote_sides_iter()
        .zip(data[32..].chunks(8))
        .map(|(entry, q)| {
            let q: QuoteOrderPacked = bytemuck::pod_read_unaligned(q);
            (
                u8::from(entry.quote_side == DrvSide::Ask),
                i64::from(q.price) * head.price_tick,
                i64::from(q.qty) * head.qty_tick,
            )
        })
        .collect();
    (head, quotes)
}

/// `(kind, client_order_id)` per event.
fn named(events: &[OrderEventAny]) -> Vec<(&'static str, String)> {
    shape(events)
        .into_iter()
        .zip(events)
        .map(|((kind, _), e)| (kind, e.client_order_id().to_string()))
        .collect()
}

/// `(kind, id)` of `kind` per id in `ids`.
fn each(kind: &'static str, ids: &[&str]) -> Vec<(&'static str, String)> {
    ids.iter().map(|id| (kind, (*id).to_string())).collect()
}

/// The reason of each `OrderRejected` in `events`.
fn rejected_reasons(events: &[OrderEventAny]) -> Vec<String> {
    events
        .iter()
        .filter_map(|e| match e {
            OrderEventAny::Rejected(r) => Some(r.reason.to_string()),
            _ => None,
        })
        .collect()
}

/// Submit `orders` as one mass replace: each is denied with its reason in
/// `reasons`, and nothing else is emitted, read, signed, sent or recorded.
async fn assert_list_denied(
    client: &DeriverseExecutionClient,
    rx: &mut UnboundedReceiver<ExecutionEvent>,
    cache: &Rc<RefCell<Cache>>,
    rpc: &ScriptedRpc,
    orders: &[OrderAny],
    reasons: &[&str],
) {
    assert_list_denied_with(mass_params(), client, rx, cache, rpc, orders, reasons).await;
}

/// [`assert_list_denied`], of a list with `params`.
async fn assert_list_denied_with(
    params: Option<Params>,
    client: &DeriverseExecutionClient,
    rx: &mut UnboundedReceiver<ExecutionEvent>,
    cache: &Rc<RefCell<Cache>>,
    rpc: &ScriptedRpc,
    orders: &[OrderAny],
    reasons: &[&str],
) {
    let calls = |rpc: &ScriptedRpc| {
        (
            rpc.calls(Method::GetLatestBlockhash),
            rpc.calls(Method::SendTransaction),
            rpc.account_calls().len(),
        )
    };
    let (before, in_flight) = (calls(rpc), client.in_flight());
    submit_list(client, cache, orders, params);
    let events = order_events(rx, orders.len()).await;
    assert_eq!(events.len(), orders.len(), "{events:?}");
    assert_eq!(reasons.len(), orders.len());
    for ((one, order), reason) in events.chunks(1).zip(orders).zip(reasons) {
        assert_eq!(
            denied_reason(one, order.client_order_id()),
            *reason,
            "{}",
            order.client_order_id()
        );
    }
    assert_eq!(calls(rpc), before, "nothing read, signed or sent");
    assert_eq!(client.in_flight(), in_flight, "no ledger entry");
}

/// Spec §1.4 and §1.9 Mass replace: a list whose `deriverse_mass_replace`
/// is not JSON `true` is no mass replace: each order is denied as before.
#[tokio::test]
async fn a_list_with_the_parameter_not_true_is_denied_as_one_order_per_transaction() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    for (n, value) in [serde_json::json!("true"), serde_json::json!(false)]
        .into_iter()
        .enumerate()
    {
        let params: Params =
            serde_json::from_value(serde_json::json!({"deriverse_mass_replace": value}))
                .expect("params");
        let orders = [
            ladder_order(&format!("L{n}-B1"), spot, OrderSide::Buy, "54.555"),
            ladder_order(&format!("L{n}-A1"), spot, OrderSide::Sell, "55.665"),
        ];
        submit_list(&client, &cache, &orders, Some(params));
        let events = order_events(&mut rx, 2).await;
        assert_eq!(events.len(), 2, "{events:?}");
        for (one, order) in events.chunks(1).zip(&orders) {
            assert_eq!(
                denied_reason(one, order.client_order_id()),
                "UNSUPPORTED_ORDER_LIST: one order per transaction"
            );
        }
    }
    assert_nothing_sent(&rpc);
    assert_eq!(client.in_flight(), 0);
}

/// Spec §1.9 Mass replace, the deny rows: each denies the whole list, with
/// the reasons of its row, before any RPC call.
#[tokio::test]
async fn every_mass_replace_deny_row_denies_the_whole_list_with_no_rpc() {
    let spot = spot_id().await;
    let unknown = InstrumentId::from("BONK-USDC.DERIVERSE");
    let list = "UNSUPPORTED_ORDER_LIST";
    let other = format!("{list}: another order was denied");

    // Row 1: not connected.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (offline, mut rx, cache) = test_client(rpc.clone());
    let orders = [
        ladder_order("R1-B1", spot, OrderSide::Buy, "54.555"),
        ladder_order("R1-A1", spot, OrderSide::Sell, "55.665"),
    ];
    let not_connected = "SUBMIT_FAILED: not connected";
    assert_list_denied(
        &offline,
        &mut rx,
        &cache,
        &rpc,
        &orders,
        &[not_connected; 2],
    )
    .await;
    assert_eq!(offline.task_count(), 0);

    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    // Row 2: more than 32 orders; orders on two instruments.
    let many: Vec<OrderAny> = (0..33)
        .map(|i| ladder_order(&format!("R2-{i}"), spot, OrderSide::Buy, "54.555"))
        .collect();
    let more = format!("{list}: more than 32 orders");
    let reasons = vec![more.as_str(); 33];
    assert_list_denied(&client, &mut rx, &cache, &rpc, &many, &reasons).await;
    let two = [
        ladder_order("R2-X", unknown, OrderSide::Buy, "54.555"),
        ladder_order("R2-S", spot, OrderSide::Sell, "55.665"),
    ];
    let instruments = format!("{list}: orders on two instruments");
    assert_list_denied(
        &client,
        &mut rx,
        &cache,
        &rpc,
        &two,
        &[instruments.as_str(); 2],
    )
    .await;
    // Row 3: an order a §1.4 row denies; the others are denied with it.
    let reduce = Flags {
        post_only: true,
        reduce_only: true,
        ..NO_FLAGS
    };
    let four = [
        ladder_order("R3-B1", spot, OrderSide::Buy, "54.555"),
        limit_at(
            "R3-A1",
            spot,
            OrderSide::Sell,
            Quantity::from("0.020000000"),
            Price::from("55.665"),
            TimeInForce::Gtc,
            reduce,
        ),
        ladder_order("R3-B2", spot, OrderSide::Buy, "54.445"),
        ladder_order("R3-A2", spot, OrderSide::Sell, "55.775"),
    ];
    let reasons = [
        other.as_str(),
        "UNSUPPORTED_REDUCE_ONLY",
        other.as_str(),
        other.as_str(),
    ];
    assert_list_denied(&client, &mut rx, &cache, &rpc, &four, &reasons).await;
    // Row 4: not post-only; contingent.
    let plain = [
        gtc("R4-B1", spot, OrderSide::Buy),
        ladder_order("R4-A1", spot, OrderSide::Sell, "55.665"),
    ];
    let not_post_only = format!("{list}: not a post-only GTC limit order");
    assert_list_denied(
        &client,
        &mut rx,
        &cache,
        &rpc,
        &plain,
        &[not_post_only.as_str(), other.as_str()],
    )
    .await;
    let oto = OrderAny::Limit(LimitOrder::new(
        trader_id(),
        strategy_id(),
        spot,
        ClientOrderId::from("R4-OTO"),
        OrderSide::Buy,
        Quantity::from("0.020000000"),
        Price::from("54.555"),
        TimeInForce::Gtc,
        None,
        true,
        false,
        false,
        None,
        None,
        None,
        Some(ContingencyType::Oto),
        None,
        Some(vec![ClientOrderId::from("R4-CHILD")]),
        None,
        None,
        None,
        None,
        None,
        UUID4::new(),
        UnixNanos::default(),
    ));
    let contingent = [oto, ladder_order("R4-A2", spot, OrderSide::Sell, "55.665")];
    let reason = format!("{list}: contingent order");
    assert_list_denied(
        &client,
        &mut rx,
        &cache,
        &rpc,
        &contingent,
        &[reason.as_str(), other.as_str()],
    )
    .await;
    // Row 5: no tick carries both prices in a u32.
    let fine = [
        ladder_order("R5-B1", spot, OrderSide::Buy, "54.875000001"),
        ladder_order("R5-B2", spot, OrderSide::Buy, "54.875"),
    ];
    let ticks = format!("{list}: a price or a quantity the ticks cannot carry");
    assert_list_denied(&client, &mut rx, &cache, &rpc, &fine, &[ticks.as_str(); 2]).await;
    assert_nothing_sent(&rpc);

    // Row 6: a submit on the instrument, sent and not landed.
    let pending = SendScript {
        status: Seq::of([None]),
        transaction: Seq::of([None]),
        epoch: Seq::of([(SLOT_A, BLOCKHASH_LVBH)]),
        searched: Seq::of([(SLOT_A, None)]),
    };
    rpc.set_send_scripts(vec![pending]);
    submit(&client, &cache, &gtc("R6-SUBMIT", spot, OrderSide::Buy));
    eventually(|| client.in_flight() == 1).await;
    drained_orders(&mut rx);
    let open = format!("{list}: a placement open on the instrument");
    let orders = [
        ladder_order("R6-B1", spot, OrderSide::Buy, "54.555"),
        ladder_order("R6-A1", spot, OrderSide::Sell, "55.665"),
    ];
    assert_list_denied(&client, &mut rx, &cache, &rpc, &orders, &[open.as_str(); 2]).await;

    // Row 7: 33 entries on the instrument, taken at `connect`.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting: Vec<(i64, u8, i64, i64)> = (0..33)
        .map(|i| {
            let side = u8::from(i % 2 == 1);
            let price = if side == 0 {
                54_000_000_000
            } else {
                56_000_000_000
            };
            (800 + i, side, LADDER_QTY_RAW, price - i * 5_000_000)
        })
        .collect();
    script_order_state(&rpc, &primary_address().await, 900, 5_000, &resting);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    assert_eq!(client.table().entries.len(), 33);
    let orders = [
        ladder_order("R7-B1", spot, OrderSide::Buy, "54.555"),
        ladder_order("R7-A1", spot, OrderSide::Sell, "55.665"),
    ];
    let resting_33 = format!("{list}: more than 32 orders resting");
    assert_list_denied(
        &client,
        &mut rx,
        &cache,
        &rpc,
        &orders,
        &[resting_33.as_str(); 2],
    )
    .await;
    assert_nothing_sent(&rpc);
}

/// Spec §1.9 Mass replace: an admitted list emits `OrderSubmitted` per
/// order in list order, and is one transaction carrying one
/// `SpotQuotesReplaceV2` with `MassCancel`, order type 3, its quotes bids
/// first, each side in list order. Refused at preflight here: each order's
/// `OrderRejected`, in quote order.
#[tokio::test]
async fn an_admitted_list_is_one_instruction_88_bids_first_in_list_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    rpc.push_send(Err(crossed_refusal()));
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("L", spot),
        mass_params(),
    );
    assert_eq!(
        named(&drained_orders(&mut rx)),
        each("Submitted", &["L-A1", "L-B1", "L-A2", "L-B2"])
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named(&events),
        each("Rejected", &["L-B1", "L-B2", "L-A1", "L-A2"])
    );
    assert_eq!(rejected_reasons(&events), [CROSSED; 4]);
    assert_eq!(rpc.sent().len(), 1);
    let (head, quotes) = sent_mass_replace(&rpc, 0);
    assert_eq!(
        (
            head.tag,
            head.bump,
            head.order_type,
            head.config.0,
            head.quotes_amount,
            head.instr_id.0
        ),
        (88, 0, 3, 1, 4, 0)
    );
    assert_eq!(
        quotes,
        [
            (0, 54_555_000_000, LADDER_QTY_RAW),
            (0, 54_445_000_000, LADDER_QTY_RAW),
            (1, 55_665_000_000, LADDER_QTY_RAW),
            (1, 55_775_000_000, LADDER_QTY_RAW),
        ]
    );
    assert_eq!(
        hex::encode(sent_venue_data(&rpc, 0)),
        "580003010c0000000000000004000000404b4c0000000000002d3101000000009f2a000001000000892a0000010000007d2b000001000000932b000001000000"
    );
}

/// Spec §1.9 Mass replace, the Submit rows: a preflight refusal rejects each
/// order, in quote order, with the endpoint's reason; the table is as it
/// was, and the next list is admitted and sent.
#[tokio::test]
async fn a_refused_mass_replace_rejects_every_order_and_leaves_the_table() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, vec![]).await;
    let table = client.table().entries;
    rpc.push_send(Err(crossed_refusal()));
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    let mut want = each("Submitted", &["L-A1", "L-B1", "L-A2", "L-B2"]);
    want.extend(each("Rejected", &["L-B1", "L-B2", "L-A1", "L-A2"]));
    assert_eq!(named(&events), want);
    assert_eq!(rejected_reasons(&events), [CROSSED; 4]);
    assert_eq!(client.table().entries, table);
    assert_eq!(client.in_flight(), 0, "terminal");

    rpc.push_send(Err(crossed_refusal()));
    let next = [
        ladder_order("M-B1", spot, OrderSide::Buy, "54.550"),
        ladder_order("M-A1", spot, OrderSide::Sell, "55.660"),
    ];
    submit_list(&client, &cache, &next, mass_params());
    let events = settled(&client, &mut rx).await;
    let mut want = each("Submitted", &["M-B1", "M-A1"]);
    want.extend(each("Rejected", &["M-B1", "M-A1"]));
    assert_eq!(named(&events), want);
    assert_eq!(
        rpc.sent().len(),
        4,
        "the two resting orders', the two lists'"
    );
}

/// Spec §1.9 Mass replace, the Submit rows: landed with a program error,
/// each order is `OrderRejected(DERIVERSE_PROGRAM_ERROR: <e>)`.
#[tokio::test]
async fn a_mass_replace_landing_with_a_program_error_rejects_every_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let on_chain = instruction_error(2, 132);
    rpc.set_send_scripts(vec![SendScript::confirmed_err(
        TX_SLOT + 1,
        vec![],
        Some(on_chain.clone()),
    )]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let orders = [
        ladder_order("L-B1", spot, OrderSide::Buy, "54.555"),
        ladder_order("L-A1", spot, OrderSide::Sell, "55.665"),
    ];
    submit_list(&client, &cache, &orders, mass_params());
    let events = settled(&client, &mut rx).await;
    let mut want = each("Submitted", &["L-B1", "L-A1"]);
    want.extend(each("Rejected", &["L-B1", "L-A1"]));
    assert_eq!(named(&events), want);
    let reason = format!("{DERIVERSE_PROGRAM_ERROR}: {on_chain}");
    assert_eq!(rejected_reasons(&events), [reason.clone(), reason]);
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Mass replace, the Submit rows: a transaction that never lands
/// cancels each order with no venue order id, in quote order; its ledger
/// entry is pruned.
#[tokio::test(start_paused = true)]
async fn an_expired_mass_replace_cancels_every_order_without_venue_id_and_is_pruned() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut script = SendScript::expires();
    script.epoch = Seq::of([(SLOT_A, BLOCKHASH_LVBH), (SLOT_A, BLOCKHASH_LVBH + 1)]);
    script.searched = Seq::of([
        (SLOT_A + ROOTING_MARGIN_SLOTS - 1, None),
        (SLOT_A + ROOTING_MARGIN_SLOTS, None),
    ]);
    rpc.set_send_scripts(vec![script]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let orders = [
        ladder_order("L-A1", spot, OrderSide::Sell, "55.665"),
        ladder_order("L-B1", spot, OrderSide::Buy, "54.555"),
    ];
    submit_list(&client, &cache, &orders, mass_params());
    let events = settled(&client, &mut rx).await;
    let mut want = each("Submitted", &["L-A1", "L-B1"]);
    want.extend(each("Canceled", &["L-B1", "L-A1"]));
    assert_eq!(named(&events), want);
    assert!(
        events.iter().all(|e| e.venue_order_id().is_none()),
        "{events:?}"
    );
    assert_eq!(client.in_flight(), 0, "pruned");
    assert_eq!(rpc.calls(Method::GetTransaction), 0);
}

/// Spec §1.9 Mass replace, the pre-send row: a blockhash error rejects each
/// order with `DERIVERSE_SUBMIT_ERROR: <e>`, nothing is sent, and the
/// list is unsent no more: the next list is sent.
#[tokio::test]
async fn a_mass_replace_that_cannot_be_signed_rejects_every_order_and_releases_its_instrument() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    rpc.fail_blockhash();
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    let mut want = each("Submitted", &["L-A1", "L-B1", "L-A2", "L-B2"]);
    want.extend(each("Rejected", &["L-B1", "L-B2", "L-A1", "L-A2"]));
    assert_eq!(named(&events), want);
    for reason in rejected_reasons(&events) {
        assert!(
            reason.starts_with(&format!("{DERIVERSE_SUBMIT_ERROR}: ")),
            "{reason}"
        );
    }
    assert_eq!(rpc.calls(Method::SendTransaction), 0, "nothing sent");
    assert_eq!(client.in_flight(), 0);

    rpc.restore_blockhash();
    rpc.push_send(Err(crossed_refusal()));
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("M", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(rejected_reasons(&events), [CROSSED; 4]);
    assert_eq!(rpc.sent().len(), 1);
}

/// Spec §1.9 Mass replace, row 6: an admitted list is unsent from the step
/// that checks it. A second list, while the first
/// waits for its blockhash before its ledger entry, is denied whole; the
/// first is then sent, alone.
#[tokio::test(start_paused = true)]
async fn a_second_list_before_the_first_is_recorded_is_denied_open() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    rpc.push_send(Err(crossed_refusal()));
    rpc.delay_blockhash_reads(Duration::from_millis(1_500));
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("L", spot),
        mass_params(),
    );
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == blockhashes + 1).await;
    assert_eq!(client.in_flight(), 0, "no ledger entry yet");
    assert_eq!(
        named(&drained_orders(&mut rx)),
        each("Submitted", &["L-A1", "L-B1", "L-A2", "L-B2"])
    );
    let open = "UNSUPPORTED_ORDER_LIST: a placement open on the instrument";
    let second = interleaved_ladder("M", spot);
    submit_list(&client, &cache, &second, mass_params());
    let events = drained_orders(&mut rx);
    assert_eq!(events.len(), 4, "{events:?}");
    for (one, order) in events.chunks(1).zip(&second) {
        assert_eq!(denied_reason(one, order.client_order_id()), open);
    }
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named(&events),
        each("Rejected", &["L-B1", "L-B2", "L-A1", "L-A2"])
    );
    assert_eq!(rpc.sent().len(), 1, "the first list only");
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), blockhashes + 1);
}

/// Spec §1.9 Mass replace, row 6: an order is unanswered from its command
/// on. A list on its instrument is denied, right after it and while it waits
/// for its blockhash, before its ledger entry: the order could land after the
/// list and rest beside it. After the order's outcome a list is sent.
#[tokio::test(start_paused = true)]
async fn a_list_before_an_order_on_its_instrument_is_recorded_is_denied_open() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    rpc.push_send(Err(crossed_refusal()));
    rpc.push_send(Err(crossed_refusal()));
    rpc.delay_blockhash_reads(Duration::from_millis(1_500));
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    let open = ["UNSUPPORTED_ORDER_LIST: a placement open on the instrument"; 4];
    submit(&client, &cache, &gtc("O-1", spot, OrderSide::Buy));
    assert_eq!(named(&drained_orders(&mut rx)), each("Submitted", &["O-1"]));
    let list = interleaved_ladder("L", spot);
    assert_list_denied(&client, &mut rx, &cache, &rpc, &list, &open).await;
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == blockhashes + 1).await;
    assert_eq!(client.in_flight(), 0, "no ledger entry yet");
    let list = interleaved_ladder("M", spot);
    assert_list_denied(&client, &mut rx, &cache, &rpc, &list, &open).await;
    let events = settled(&client, &mut rx).await;
    assert_eq!(named(&events), each("Rejected", &["O-1"]));
    assert_eq!(rpc.sent().len(), 1, "the order only");

    let list = interleaved_ladder("N", spot);
    submit_list(&client, &cache, &list, mass_params());
    let events = settled(&client, &mut rx).await;
    assert_eq!(rejected_reasons(&events), [CROSSED; 4]);
    assert_eq!(rpc.sent().len(), 2, "then the list");
}

/// The reason of a command the session's end finds unsent (spec §1.9
/// Unsent).
const SESSION_ENDED: &str = "DERIVERSE_SUBMIT_ERROR: the session ended before the send";

/// Spec §1.9 Unsent: an order the session's end finds unsent, its task not
/// run yet or waiting for its blockhash, is rejected at the disconnect.
/// Nothing is sent, then or after the next `connect`, which emits nothing
/// more for it and warns of no order in flight.
#[tokio::test(start_paused = true)]
async fn an_order_unsent_at_the_session_s_end_is_rejected_once() {
    let spot = spot_id().await;
    for waits in [false, true] {
        let rpc = Arc::new(ScriptedRpc::mainnet());
        let (mut client, mut rx, cache) = connected(rpc.clone()).await;
        rpc.delay_blockhash_reads(Duration::from_millis(1_500));
        let blockhashes = rpc.calls(Method::GetLatestBlockhash);
        submit(&client, &cache, &gtc("O-1", spot, OrderSide::Buy));
        if waits {
            eventually(|| rpc.calls(Method::GetLatestBlockhash) == blockhashes + 1).await;
        }
        client.disconnect().await.unwrap();
        let events = drained_orders(&mut rx);
        assert_eq!(
            named(&events),
            [("Submitted", "O-1".into()), ("Rejected", "O-1".into())],
            "waits: {waits}"
        );
        assert_eq!(rejected_reasons(&events), [SESSION_ENDED]);
        for e in &events {
            cache.borrow_mut().update_order(e).expect("cache event");
        }

        rpc.delay_blockhash_reads(Duration::ZERO);
        capture_logs();
        client.connect().await.expect("reconnect");
        tokio::time::sleep(Duration::from_secs(5)).await;
        let warned = captured_logs()
            .into_iter()
            .any(|(_, msg)| msg.contains("[log:in-flight-no-ledger-entry]"));
        assert!(!warned, "waits: {waits}");
        assert!(drained_orders(&mut rx).is_empty(), "waits: {waits}");
        assert!(rpc.sent().is_empty(), "waits: {waits}");
        assert_eq!(client.in_flight(), 0);
    }
}

/// Spec §1.9 Unsent: the session can end while the order's task runs on
/// another thread, where its abort does not stop it. The disconnect rejects
/// the order; the task then finds its record gone, sends nothing and emits
/// nothing more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_order_whose_task_outruns_the_session_s_end_is_rejected_once() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    let idle = Arc::strong_count(&rpc);
    client.connect().await.expect("connect");
    drain(&mut rx);
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    let release = rpc.block_next_blockhash_read();
    submit(&client, &cache, &gtc("O-1", spot, OrderSide::Buy));
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == blockhashes + 1).await;
    client.disconnect().await.unwrap();
    let events = drained_orders(&mut rx);
    assert_eq!(
        named(&events),
        [("Submitted", "O-1".into()), ("Rejected", "O-1".into())]
    );
    assert_eq!(rejected_reasons(&events), [SESSION_ENDED]);

    release.send(()).expect("the task waits for its blockhash");
    // No task holds the endpoint any more: the order's has ended.
    eventually(|| Arc::strong_count(&rpc) == idle).await;
    assert!(rpc.sent().is_empty(), "nothing sent");
    assert!(drained_orders(&mut rx).is_empty(), "no second event");
    assert_eq!(client.in_flight(), 0);
}

/// Spec §1.9 Unsent: a cancel and a mass cancel the session's end finds
/// unsent are rejected at the disconnect, one event per target under the
/// command's id. The orders stay in the table, and the next session's cancel
/// is sent.
#[tokio::test(start_paused = true)]
async fn a_cancel_unsent_at_the_session_s_end_is_rejected_once() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, _cache) = with_two_resting_orders(&rpc, vec![]).await;
    let sent = rpc.sent().len();
    let one = cancel(spot, "O-BUY", vid(700));
    let id = one.command_id;
    client.cancel_order(one).unwrap();
    client.disconnect().await.unwrap();
    let events = drained_orders(&mut rx);
    assert_eq!(
        cancel_rejected(&events, "O-BUY", 700),
        (SESSION_ENDED.to_string(), Some(id))
    );

    client.connect().await.expect("reconnect");
    drain(&mut rx);
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    client.disconnect().await.unwrap();
    let events = drained_orders(&mut rx);
    assert_eq!(events.len(), 2, "{events:?}");
    let mut events = events;
    events.sort_by_key(|e| e.venue_order_id().map(|v| v.to_string()));
    for (one, (order, old)) in events.chunks(1).zip([("O-BUY", 700), ("O-SELL", 701)]) {
        assert_eq!(cancel_rejected(one, order, old).0, SESSION_ENDED);
    }
    assert_eq!(rpc.sent().len(), sent, "nothing sent");
    assert_eq!(client.in_flight(), 0);
    assert_eq!(client.table().entries.len(), 2, "the orders stay");

    client.connect().await.expect("reconnect");
    client
        .cancel_order(cancel(spot, "O-BUY", vid(700)))
        .unwrap();
    eventually(|| rpc.sent().len() == sent + 1).await;
}

/// Spec §1.9 Mass replace, row 6: a replace that waits for its blockhash,
/// before its ledger entry, is unanswered. A list that names its order is
/// denied: the replace could land first and leave the order on the book under
/// another venue order id. The replace is then sent, alone.
#[tokio::test(start_paused = true)]
async fn a_list_before_a_replace_on_its_instrument_is_recorded_is_denied_open() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, vec![]).await;
    rpc.push_send(Err(crossed_refusal()));
    rpc.delay_blockhash_reads(Duration::from_millis(1_500));
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    let sent = rpc.sent().len();
    client
        .modify_order(modify(spot, "O-BUY", None, None, Some("76.000000000")))
        .unwrap();
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == blockhashes + 1).await;
    assert_eq!(client.in_flight(), 0, "no ledger entry yet");
    let open = "UNSUPPORTED_ORDER_LIST: a placement open on the instrument";
    let list = [ladder_order("M-B1", spot, OrderSide::Buy, "54.555")];
    let names = take_off_params(serde_json::json!(["O-BUY"]));
    assert_list_denied_with(names, &client, &mut rx, &cache, &rpc, &list, &[open]).await;
    let outcomes = modify_outcomes(&settled(&client, &mut rx).await);
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!((outcomes[0].0, outcomes[0].2), ("ModifyRejected", vid(700)));
    assert_eq!(rpc.sent().len(), sent + 1, "the replace only");
}

/// Spec §1.9 Replace, row 6, a list on the instrument: a modify is denied
/// while a list waits for its blockhash, and while it is sent and unanswered,
/// whether the list names the order or not. The replace could land first and
/// leave a named order on the book under another venue order id. After the
/// list's outcome, here refused on chain, a modify is sent.
#[tokio::test(start_paused = true)]
async fn a_modify_while_a_list_on_its_instrument_is_unanswered_is_denied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let err = instruction_error(2, 175);
    let mut refused = SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(err.clone()));
    refused.status = Seq::of([None, Some(confirmed_status(TX_SLOT + 1, Some(err)))]);
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, vec![refused]).await;
    rpc.delay_blockhash_reads(Duration::from_millis(1_500));
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    let sent = rpc.sent().len();
    let denied = |rx: &mut UnboundedReceiver<ExecutionEvent>, when: &str| {
        for (id, old) in [("O-BUY", 700), ("O-SELL", 701)] {
            client
                .modify_order(modify(spot, id, None, None, Some("76.000000000")))
                .unwrap();
            let outcomes = modify_outcomes(&drained_orders(rx));
            assert_eq!(outcomes.len(), 1, "{when}: {id}: {outcomes:?}");
            let (kind, order, venue, reason, _) = &outcomes[0];
            assert_eq!((*kind, order.as_str()), ("ModifyDenied", id), "{when}");
            assert_eq!(*venue, vid(old), "{when}");
            assert_eq!(reason, DERIVERSE_MODIFY_IN_FLIGHT, "{when}");
        }
    };
    let list = [ladder_order("M-B1", spot, OrderSide::Buy, "54.555")];
    submit_list(
        &client,
        &cache,
        &list,
        take_off_params(serde_json::json!(["O-BUY"])),
    );
    assert_eq!(
        named(&drained_orders(&mut rx)),
        each("Submitted", &["M-B1"])
    );
    eventually(|| rpc.calls(Method::GetLatestBlockhash) == blockhashes + 1).await;
    assert_eq!(client.in_flight(), 0, "no ledger entry yet");
    denied(&mut rx, "before the list is recorded");
    eventually(|| client.in_flight() == 1).await;
    denied(&mut rx, "the list sent");
    assert_eq!(rpc.calls(Method::GetLatestBlockhash), blockhashes + 1);
    let events = settled(&client, &mut rx).await;
    assert_eq!(named(&events), each("Rejected", &["M-B1"]));
    assert_eq!(rpc.sent().len(), sent + 1, "the list only");
    rpc.push_send(Err(crossed_refusal()));
    client
        .modify_order(modify(spot, "O-BUY", None, None, Some("76.000000000")))
        .unwrap();
    let outcomes = modify_outcomes(&settled(&client, &mut rx).await);
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!((outcomes[0].0, outcomes[0].2), ("ModifyRejected", vid(700)));
    assert_eq!(rpc.sent().len(), sent + 2, "then the replace");
}

/// Spec §1.9 Unsent: a disconnect right after the command aborts the list's
/// task before it runs, and rejects each of its orders. After the next
/// `connect` a list on the instrument is sent.
#[tokio::test]
async fn a_list_unsent_at_the_session_s_end_is_rejected_and_releases_its_instrument() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    let blockhashes = rpc.calls(Method::GetLatestBlockhash);
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("L", spot),
        mass_params(),
    );
    client.disconnect().await.unwrap();
    // The runtime drops the aborted task's future when it next runs.
    tokio::task::yield_now().await;
    assert_eq!(
        rpc.calls(Method::GetLatestBlockhash),
        blockhashes,
        "never ran"
    );
    let events = drained_orders(&mut rx);
    let mut want = each("Submitted", &["L-A1", "L-B1", "L-A2", "L-B2"]);
    want.extend(each("Rejected", &["L-B1", "L-B2", "L-A1", "L-A2"]));
    assert_eq!(named(&events), want);
    assert_eq!(rejected_reasons(&events), [SESSION_ENDED; 4]);
    assert_eq!(client.in_flight(), 0);

    client.connect().await.expect("reconnect");
    drain(&mut rx);
    rpc.push_send(Err(crossed_refusal()));
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("M", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(rejected_reasons(&events), [CROSSED; 4]);
    assert_eq!(rpc.sent().len(), 1);
}

/// Spec Invariant 17: a mass replace's retained ledger entry is re-polled at
/// the next `connect` and resolves by its rows; its orders, in flight in the
/// cache, are named by that entry: no warning of an order in flight with no
/// ledger entry.
#[tokio::test(start_paused = true)]
async fn reconnect_repolls_a_retained_mass_replace_and_warns_of_no_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (mut client, mut rx, cache) = connected(rpc.clone()).await;
    let on_chain = instruction_error(2, 132);
    let mut script = SendScript::confirmed_err(TX_SLOT + 1, vec![], Some(on_chain.clone()));
    script.status = Seq::of([
        None,
        Some(confirmed_status(TX_SLOT + 1, Some(on_chain.clone()))),
    ]);
    rpc.set_send_scripts(vec![script]);
    let orders = [
        ladder_order("L-A1", spot, OrderSide::Sell, "55.665"),
        ladder_order("L-B1", spot, OrderSide::Buy, "54.555"),
    ];
    submit_list(&client, &cache, &orders, mass_params());
    // As a node does: the orders are in flight in the cache.
    for e in drained_orders(&mut rx) {
        cache.borrow_mut().update_order(&e).expect("cache event");
    }
    eventually(|| rpc.sent().len() == 1 && rpc.status_calls(&tx_signature(&rpc.sent()[0])) == 1)
        .await;
    client.disconnect().await.unwrap();
    assert_eq!(client.in_flight(), 1, "retained across the teardown");
    capture_logs();
    client.connect().await.expect("reconnect");
    let events = settled(&client, &mut rx).await;
    assert_eq!(named(&events), each("Rejected", &["L-B1", "L-A1"]));
    let reason = format!("{DERIVERSE_PROGRAM_ERROR}: {on_chain}");
    assert_eq!(rejected_reasons(&events), [reason.clone(), reason]);
    assert_eq!(
        rpc.calls(Method::SendTransaction),
        1,
        "re-polled, never re-sent"
    );
    let warned: Vec<String> = captured_logs()
        .into_iter()
        .filter(|(_, msg)| msg.contains("[log:in-flight-no-ledger-entry]"))
        .map(|(_, msg)| msg)
        .collect();
    assert!(warned.is_empty(), "{warned:?}");
}

// ── Client: applying a landed mass replace (spec §1.9 Apply) ──

/// The bids-first ladder: B1 54.555, B2 54.445, A1 55.665, A2 55.775, ids
/// `{prefix}-B1` and so on.
fn bids_first_ladder(prefix: &str, spot: InstrumentId) -> [OrderAny; 4] {
    [
        ladder_order(&format!("{prefix}-B1"), spot, OrderSide::Buy, "54.555"),
        ladder_order(&format!("{prefix}-B2"), spot, OrderSide::Buy, "54.445"),
        ladder_order(&format!("{prefix}-A1"), spot, OrderSide::Sell, "55.665"),
        ladder_order(&format!("{prefix}-A2"), spot, OrderSide::Sell, "55.775"),
    ]
}

/// The venue's place of the ladder, in its log order: 801 and 802 the bids,
/// 803 and 804 the asks, each resting whole.
fn ladder_placed() -> [(i64, u8, i64, i64); 4] {
    [
        (801, 0, LADDER_QTY_RAW, 54_555_000_000),
        (802, 0, LADDER_QTY_RAW, 54_445_000_000),
        (803, 1, LADDER_QTY_RAW, 55_665_000_000),
        (804, 1, LADDER_QTY_RAW, 55_775_000_000),
    ]
}

/// The table's entries once the ladder rests whole.
fn ladder_entries() -> BTreeMap<(u32, i64), Entry> {
    ladder_placed()
        .into_iter()
        .map(|(id, side, qty, px)| ((0, id), entry(side, px, qty, qty)))
        .collect()
}

/// `(kind, venue_order_id, client_order_id)` per event.
fn named_at(events: &[OrderEventAny]) -> Vec<(&'static str, Option<VenueOrderId>, String)> {
    shape(events)
        .into_iter()
        .zip(events)
        .map(|((kind, v), e)| (kind, v, e.client_order_id().to_string()))
        .collect()
}

/// Spec §1.9 Apply, the mass replace rows: landed whole, each tag-17 line
/// takes the entry it names off (its order's `OrderCanceled`); then each
/// order's group, bids first, is its `OrderAccepted` under the venue order
/// its `P` names, and its entry.
#[tokio::test]
async fn a_mass_replace_lands_and_each_order_is_accepted_in_the_venue_s_order() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let removed = [(700, 0, QTY_RAW), (701, 1, QTY_RAW)];
    let landed = mass_replace_lines(65, 0, &removed, &ladder_placed(), 30);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, scripts).await;
    submit_list(
        &client,
        &cache,
        &bids_first_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    let s = |v: Option<VenueOrderId>, c: &str| (v, c.to_string());
    let shown: Vec<_> = named_at(&events)
        .into_iter()
        .skip(4)
        .map(|(k, v, c)| (k, s(v, &c)))
        .collect();
    assert_eq!(
        shown,
        [
            ("Canceled", s(vid(700), "O-BUY")),
            ("Canceled", s(vid(701), "O-SELL")),
            ("Accepted", s(vid(801), "L-B1")),
            ("Accepted", s(vid(802), "L-B2")),
            ("Accepted", s(vid(803), "L-A1")),
            ("Accepted", s(vid(804), "L-A2")),
        ]
    );
    assert_eq!(
        named(&events[..4]),
        each("Submitted", &["L-B1", "L-B2", "L-A1", "L-A2"])
    );
    assert_eq!(client.table().entries, ladder_entries());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// The `SpotQuotesReplaceV2` of sent transaction `index`, which names orders:
/// its flags, and per quote its `(side, price)`, raw, and the venue order id
/// it takes off.
fn sent_partial_replace(rpc: &ScriptedRpc, index: usize) -> (u8, Vec<(u8, i64, i64)>) {
    let data = sent_venue_data(rpc, index);
    let head: SpotQuotesReplaceDataV2 = bytemuck::pod_read_unaligned(&data[..32]);
    let n = usize::from(head.quotes_amount);
    assert_eq!(data.len(), 32 + (8 + 8) * n);
    let (quotes, ids) = data[32..].split_at(8 * n);
    let quotes = head
        .quote_sides_iter()
        .zip(quotes.chunks(8).zip(ids.chunks(8)))
        .map(|(entry, (q, id))| {
            let q: QuoteOrderPacked = bytemuck::pod_read_unaligned(q);
            (
                u8::from(entry.quote_side == DrvSide::Ask),
                i64::from(q.price) * head.price_tick,
                i64::from_le_bytes(id.try_into().expect("8 bytes")),
            )
        })
        .collect();
    (head.config.0, quotes)
}

/// Spec §1.9 Mass replace, `deriverse_take_off`: the list goes without
/// `MassCancel` and names the order it takes off with the first quote of
/// that order's side; landed, that order is `OrderCanceled` by its tag-13
/// line, the list's orders are accepted, and the other order stays, its
/// entry as it was.
#[tokio::test]
async fn a_list_that_names_an_order_takes_it_off_and_leaves_the_others() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = partial_replace_lines(65, 0, &[(700, 0, QTY_RAW)], &ladder_placed(), 30);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, scripts).await;
    let kept = client.table().entries[&(0, 701)];
    submit_list(
        &client,
        &cache,
        &bids_first_ladder("L", spot),
        take_off_params(serde_json::json!(["O-BUY"])),
    );
    let events = settled(&client, &mut rx).await;
    let shown: Vec<_> = named_at(&events).into_iter().skip(4).collect();
    let s = |k: &'static str, id: i64, c: &str| (k, vid(id), c.to_string());
    assert_eq!(
        shown,
        [
            s("Canceled", 700, "O-BUY"),
            s("Accepted", 801, "L-B1"),
            s("Accepted", 802, "L-B2"),
            s("Accepted", 803, "L-A1"),
            s("Accepted", 804, "L-A2"),
        ]
    );
    assert_eq!(
        sent_partial_replace(&rpc, 2),
        (
            0,
            vec![
                (0, 54_555_000_000, 700),
                (0, 54_445_000_000, 0),
                (1, 55_665_000_000, 0),
                (1, 55_775_000_000, 0),
            ]
        )
    );
    let mut entries = ladder_entries();
    entries.insert((0, 701), kept);
    assert_eq!(client.table().entries, entries);
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Mass replace, `deriverse_take_off`: a named order goes with a
/// quote of its own side, whatever the order of the names and of the list;
/// a name that is no entry of the instrument takes nothing off.
#[tokio::test]
async fn each_named_order_goes_with_a_quote_of_its_side_and_an_unknown_name_with_none() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, vec![]).await;
    for (n, (names, old_ids)) in [
        (
            serde_json::json!(["GONE", "O-SELL", "O-BUY"]),
            [700, 0, 701, 0],
        ),
        (serde_json::json!(["GONE"]), [0; 4]),
        (serde_json::json!([]), [0; 4]),
    ]
    .into_iter()
    .enumerate()
    {
        // The last two lists are the same instruction.
        let hash = other_blockhash(0x60 + u8::try_from(n).expect("three lists"));
        rpc.set_blockhashes(Seq::of([(hash, BLOCKHASH_LVBH)]));
        rpc.push_send(Err(crossed_refusal()));
        submit_list(
            &client,
            &cache,
            &interleaved_ladder(&format!("L{n}"), spot),
            take_off_params(names),
        );
        let events = settled(&client, &mut rx).await;
        assert_eq!(rejected_reasons(&events), [CROSSED; 4]);
        let (flags, quotes) = sent_partial_replace(&rpc, 2 + n);
        assert_eq!(flags, 0);
        let sides: Vec<u8> = quotes.iter().map(|q| q.0).collect();
        assert_eq!(sides, [0, 0, 1, 1]);
        let ids: Vec<i64> = quotes.iter().map(|q| q.2).collect();
        assert_eq!(ids, old_ids, "list {n}");
    }
    assert_eq!(client.table().entries.len(), 2, "a refused list takes none");
}

/// Spec §1.9 Mass replace, `deriverse_take_off`: the venue skips a named
/// order that rests no more. The list lands whole, and the order, of which
/// no line speaks, keeps its entry until its own close is read.
#[tokio::test]
async fn a_named_order_the_venue_skipped_is_not_canceled_by_the_list() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = partial_replace_lines(65, 0, &[], &ladder_placed(), 30);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, scripts).await;
    submit_list(
        &client,
        &cache,
        &bids_first_ladder("L", spot),
        take_off_params(serde_json::json!(["O-BUY"])),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named(&events[4..]),
        each("Accepted", &["L-B1", "L-B2", "L-A1", "L-A2"])
    );
    let entries = client.table().entries;
    assert_eq!(entries.len(), 6);
    assert!(entries.contains_key(&(0, 700)));
}

/// Spec §1.9 Mass replace, `deriverse_take_off`: a value that is no array of
/// distinct client order ids, and more orders named on a side than the list
/// places on it, deny the whole list.
#[tokio::test]
async fn a_list_whose_names_cannot_be_taken_off_is_denied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, vec![]).await;
    let names = "UNSUPPORTED_ORDER_LIST: deriverse_take_off is not an array of distinct \
                 client order ids";
    let more = "UNSUPPORTED_ORDER_LIST: more orders to take off than to place on a side";
    for (n, (take_off, reason)) in [
        (serde_json::json!("O-BUY"), names),
        (serde_json::json!(null), names),
        (serde_json::json!(["O-BUY", 7]), names),
        (serde_json::json!([""]), names),
        (serde_json::json!(["O-BUY", "O-BUY"]), names),
        (serde_json::json!(["O-SELL", "O-BUY"]), more),
    ]
    .into_iter()
    .enumerate()
    {
        let asks = [
            ladder_order(&format!("D{n}-A1"), spot, OrderSide::Sell, "55.665"),
            ladder_order(&format!("D{n}-A2"), spot, OrderSide::Sell, "55.775"),
        ];
        assert_list_denied_with(
            take_off_params(take_off),
            &client,
            &mut rx,
            &cache,
            &rpc,
            &asks,
            &[reason; 2],
        )
        .await;
    }
    assert_eq!(client.table().entries.len(), 2);
}

/// `n` orders of client 65 on instrument 0, venue order ids from 800, bids
/// at the even ones, each at its own price.
fn resting_ladder(n: i64) -> Vec<(i64, u8, i64, i64)> {
    (0..n)
        .map(|i| {
            let side = u8::from(i % 2 == 1);
            let price = [54_000_000_000, 56_000_000_000][usize::from(side)];
            (800 + i, side, LADDER_QTY_RAW, price - i * 5_000_000)
        })
        .collect()
}

/// Spec §1.9 Mass replace, `deriverse_take_off`: the orders that stay and
/// the list's are 32 at most, so that a later mass replace can take them
/// all off.
#[tokio::test]
async fn a_list_that_would_leave_more_than_32_orders_resting_is_denied() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    script_order_state(
        &rpc,
        &primary_address().await,
        900,
        5_000,
        &resting_ladder(31),
    );
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    let two = |p: &str| {
        [
            ladder_order(&format!("{p}-B1"), spot, OrderSide::Buy, "54.555"),
            ladder_order(&format!("{p}-A1"), spot, OrderSide::Sell, "55.665"),
        ]
    };
    assert_list_denied_with(
        take_off_params(serde_json::json!([])),
        &client,
        &mut rx,
        &cache,
        &rpc,
        &two("M"),
        &["UNSUPPORTED_ORDER_LIST: more than 32 orders resting"; 2],
    )
    .await;
    // 32 with one: admitted.
    rpc.push_send(Err(crossed_refusal()));
    submit_list(
        &client,
        &cache,
        &two("N")[..1],
        take_off_params(serde_json::json!([])),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(rejected_reasons(&events), [CROSSED]);
}

/// The largest list, 32 quotes that each name an order, is one transaction
/// within the network's 1,232 bytes.
#[tokio::test]
async fn thirty_two_quotes_that_each_name_an_order_fit_one_transaction() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let resting = resting_ladder(32);
    let ladder = |p: &str, down: i64| -> Vec<OrderAny> {
        let order = |(i, (_, side, _, price)): (usize, &(i64, u8, i64, i64))| {
            let side = [OrderSide::Buy, OrderSide::Sell][usize::from(*side)];
            let price = (price - down) as f64 / 1e9;
            ladder_order(&format!("{p}-{i}"), spot, side, &format!("{price:.3}"))
        };
        resting.iter().enumerate().map(order).collect()
    };
    let landed = mass_replace_lines(65, 0, &[], &bids_then_asks(&resting), 30);
    rpc.set_send_scripts(vec![SendScript::confirmed(TX_SLOT, landed)]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit_list(&client, &cache, &ladder("A", 0), mass_params());
    settled(&client, &mut rx).await;
    assert_eq!(client.table().entries.len(), 32);
    rpc.push_send(Err(crossed_refusal()));
    let names: Vec<String> = (0..32).map(|i| format!("A-{i}")).collect();
    submit_list(
        &client,
        &cache,
        &ladder("B", 5_000_000),
        take_off_params(serde_json::json!(names)),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(rejected_reasons(&events), [CROSSED; 32]);
    let (_, quotes) = sent_partial_replace(&rpc, 1);
    let named: BTreeSet<i64> = quotes.iter().map(|q| q.2).collect();
    assert_eq!(named, (800..832).collect());
    let bytes = rpc.sent()[1].trim_end_matches('=').len() * 3 / 4;
    assert!(bytes <= 1_232, "{bytes} bytes");
}

/// `orders`, the bids before the asks, each side as it was.
fn bids_then_asks(orders: &[(i64, u8, i64, i64)]) -> Vec<(i64, u8, i64, i64)> {
    let mut sorted = orders.to_vec();
    sorted.sort_by_key(|o| o.1);
    sorted
}

/// Spec §1.9 Apply, the mass replace rows: the venue logs the bids' groups
/// first, each side in quote order, whatever the list's order: an
/// interleaved list's orders are named by side and rank.
#[tokio::test]
async fn an_interleaved_list_names_each_order_by_side_and_rank() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let landed = mass_replace_lines(65, 0, &[], &ladder_placed(), 30);
    rpc.set_send_scripts(vec![SendScript::confirmed(TX_SLOT, landed)]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit_list(
        &client,
        &cache,
        &interleaved_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named_at(&events[4..]),
        [
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Accepted", vid(802), "L-B2".to_string()),
            ("Accepted", vid(803), "L-A1".to_string()),
            ("Accepted", vid(804), "L-A2".to_string()),
        ]
    );
    assert_eq!(client.table().entries, ladder_entries());
}

/// Spec §1.9 Apply, the submit's first row per order: an order the venue
/// placed at another price than its wire price is `OrderAccepted`, then,
/// after its group's last line, `OrderUpdated` at `P.price` and `P.qty`.
#[tokio::test]
async fn a_mass_replace_order_the_venue_placed_at_another_price_is_updated() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let mut placed = ladder_placed();
    placed[2].3 = 55_660_000_000;
    let landed = mass_replace_lines(65, 0, &[], &placed, 30);
    rpc.set_send_scripts(vec![SendScript::confirmed(TX_SLOT, landed)]);
    let (client, mut rx, cache) = connected(rpc.clone()).await;
    submit_list(
        &client,
        &cache,
        &bids_first_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named_at(&events[4..]),
        [
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Accepted", vid(802), "L-B2".to_string()),
            ("Accepted", vid(803), "L-A1".to_string()),
            ("Updated", vid(803), "L-A1".to_string()),
            ("Accepted", vid(804), "L-A2".to_string()),
        ]
    );
    let OrderEventAny::Updated(u) = &events[7] else {
        panic!("{events:?}");
    };
    assert_eq!(
        (
            u.price.map(|p| p.to_string()),
            u.quantity.to_string(),
            u.causation_id
        ),
        (
            Some("55.660000000".to_string()),
            "0.020000000".to_string(),
            None
        )
    );
    assert_eq!(client.table().entries[&(0, 803)].price, 55_660_000_000);
}

/// Spec §1.9 Apply, the take-off wait, for a mass replace's poll: its
/// tag-17 line left 0.05 of 700 where the table holds 0.06 (a fill of 0.01
/// landed first). Hinted, the fill is applied during the wait: the old
/// order's maker `OrderFilled`, then its `OrderCanceled`, then the list's
/// orders. With no fill, the last hand-over applies it as it is: the old
/// order's report, `CANCELED` with 0.05 filled of its 0.1, in place of its
/// `OrderCanceled`.
#[tokio::test(start_paused = true)]
async fn a_short_tag_17_line_waits_then_reports_the_fill() {
    let spot = spot_id().await;
    let list = || {
        [
            ladder_order("L-B1", spot, OrderSide::Buy, "54.555"),
            ladder_order("L-A1", spot, OrderSide::Sell, "55.665"),
        ]
    };
    let placed = [
        (801, 0, LADDER_QTY_RAW, 54_555_000_000),
        (802, 1, LADDER_QTY_RAW, 55_665_000_000),
    ];
    let lines = mass_replace_lines(65, 0, &[(700, 0, 50_000_000)], &placed, 5_004);

    // A hinted fill during the wait.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache, feed) = hinted_with_an_order_on_chain(&rpc).await;
    let fill = swap_logs(700, 0, 10_000_000, 56, 5_000, false);
    landed(&rpc, "FILL", 905, fill.clone());
    rpc.set_send_scripts(vec![SendScript::confirmed(907, lines.clone())]);
    capture_logs();
    submit_list(&client, &cache, &list(), mass_params());
    eventually(|| rpc.calls(Method::GetTransaction) == 1).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(named(&orders), each("Submitted", &["L-B1", "L-A1"]));
    assert_eq!(client.in_flight(), 1, "not applied yet");
    assert!(feed.notify("FILL", 905, fill));
    eventually(|| client.in_flight() == 0 && client.task_count() == HINTED_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(reports.is_empty(), "{reports:?}");
    assert_eq!(
        named_at(&orders),
        [
            ("Filled", vid(700), "O-REST".to_string()),
            ("Canceled", vid(700), "O-REST".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Accepted", vid(802), "L-A1".to_string()),
        ]
    );
    assert_eq!(take_off_waits().len(), 2);

    // No fill: the last hand-over.
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    rpc.set_send_scripts(vec![SendScript::confirmed(907, lines)]);
    capture_logs();
    // Confirmed at the first poll, one poll interval after the send.
    let confirmed = tokio::time::Instant::now() + hand_over_pause();
    submit_list(&client, &cache, &list(), mass_params());
    drained_orders(&mut rx);
    let last = confirmed + hand_over_pause() * (HINT_ATTEMPTS - 1);
    tokio::time::sleep_until(last - A_LITTLE).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(
        reports.is_empty() && orders.is_empty(),
        "{reports:?} {orders:?}"
    );
    assert_eq!(client.in_flight(), 1, "not applied yet");
    tokio::time::sleep_until(last + A_LITTLE).await;
    assert_eq!(take_off_waits().len(), HINT_ATTEMPTS as usize);
    eventually(|| client.in_flight() == 0 && client.task_count() == IDLE_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [(
            "0-700".to_string(),
            Some("O-REST".to_string()),
            OrderStatus::Canceled,
            "0.100000000".to_string(),
            "0.050000000".to_string()
        )]
    );
    assert_eq!(
        named_at(&orders),
        [
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Accepted", vid(802), "L-A1".to_string()),
        ]
    );
}

/// Spec §1.9 Apply and Re-base: an old order filled in full before the
/// mass replace landed has no tag-17 line; after the apply it is still an
/// entry, with no error. The next read lacks it and the venue counts one
/// more filled order: it closes `FILLED` by its report.
#[tokio::test(start_paused = true)]
async fn an_old_order_filled_in_full_before_the_landing_closes_by_the_venue_s_count() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let old = [(700, 0, QTY_RAW, PX_RAW), (701, 1, QTY_RAW, 78_000_000_000)];
    common::script_order_state_counting(&rpc, &primary, 900, 5_000, &old, (7, 0));
    let placed = [
        (801, 0, LADDER_QTY_RAW, 54_555_000_000),
        (802, 1, LADDER_QTY_RAW, 55_665_000_000),
    ];
    let landed = mass_replace_lines(65, 0, &[(700, 0, QTY_RAW)], &placed, 5_001);
    rpc.set_send_scripts(vec![SendScript::confirmed(905, landed)]);
    let (mut client, mut rx, cache) = test_client(rpc.clone());
    cache_open(&cache, &gtc("O-OLD-B", spot, OrderSide::Buy), 700);
    cache_open(&cache, &gtc("O-OLD-A", spot, OrderSide::Sell), 701);
    client.connect().await.expect("connect");
    drain(&mut rx);
    capture_logs();
    let list = [
        ladder_order("L-B1", spot, OrderSide::Buy, "54.555"),
        ladder_order("L-A1", spot, OrderSide::Sell, "55.665"),
    ];
    submit_list(&client, &cache, &list, mass_params());
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named_at(&events[2..]),
        [
            ("Canceled", vid(700), "O-OLD-B".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Accepted", vid(802), "L-A1".to_string()),
        ]
    );
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(keys, [701, 801, 802]);
    assert!(captured_logs().iter().all(|(l, _)| *l != log::Level::Error));

    let now = [
        (801, 0, LADDER_QTY_RAW, 54_555_000_000),
        (802, 1, LADDER_QTY_RAW, 55_665_000_000),
    ];
    common::script_order_state_counting(&rpc, &primary, 910, 5_007, &now, (7, 1));
    tokio::time::sleep(3 * PASS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert!(orders.is_empty(), "{orders:?}");
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [(
            "0-701".to_string(),
            Some("O-OLD-A".to_string()),
            OrderStatus::Filled,
            "0.100000000".to_string(),
            "0.100000000".to_string()
        )]
    );
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(keys, [801, 802]);
}

/// Spec §1.9 Re-base, the deferral: reads taken after a mass replace
/// landed and before it is applied keep the old entry, with no error, and
/// leave the new orders out (an open placement); once the poll applies the
/// mass replace, its events come and a later read settles.
#[tokio::test(start_paused = true)]
async fn a_read_between_a_mass_replace_landing_and_its_apply_keeps_the_old_entries() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    let placed = [(801, 0, LADDER_QTY_RAW, 54_555_000_000)];
    let mut late = SendScript::confirmed(
        905,
        mass_replace_lines(65, 0, &[(700, 0, 60_000_000)], &placed, 5_001),
    );
    let mut status = vec![None; 30];
    status.push(Some(confirmed_status(905, None)));
    late.status = Seq::of(status);
    rpc.set_send_scripts(vec![late]);
    capture_logs();
    let list = [ladder_order("L-B1", spot, OrderSide::Buy, "54.555")];
    submit_list(&client, &cache, &list, mass_params());
    drained_orders(&mut rx);
    script_order_state(&rpc, &primary, 910, 5_005, &placed);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert!(drained_orders(&mut rx).is_empty());
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(
        keys,
        [700],
        "the old entry stays; the new order is left out"
    );
    assert_eq!(client.table().base[&0], (910, 5_005));
    assert_eq!(errors_holding("0-700"), Vec::<String>::new());
    assert_eq!(drops_holding("0-700"), Vec::<String>::new());

    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(
        named_at(&drained_orders(&mut rx)),
        [
            ("Canceled", vid(700), "O-REST".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
        ]
    );
    let keys: Vec<i64> = client.table().entries.keys().map(|k| k.1).collect();
    assert_eq!(keys, [801]);
    assert!(client.table().base[&0].0 > 910, "a later read settled");
    assert!(captured_logs().iter().all(|(l, _)| *l != log::Level::Error));
}

/// Spec §1.9 Apply, the mass replace's anomaly row: logs cut after the
/// second group. The orders before the cut are `OrderAccepted`, the others
/// get no event, no entry is made, one error names the cut, and the ledger
/// entry is retained on the anomaly row: no open placement, so the next
/// list is admitted and sent. A later read adopts the four resting orders,
/// the first two under their client order ids.
#[tokio::test(start_paused = true)]
async fn a_mass_replace_whose_log_is_cut_accepts_the_orders_before_the_cut_and_frees_the_instrument(
) {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    let whole = mass_replace_lines(65, 0, &[(700, 0, 60_000_000)], &ladder_placed(), 5_001);
    // The invoke line, tag 16, tag 17, the first two groups; then the cut.
    let mut cut = whole[..7].to_vec();
    cut.push(LOG_TRUNCATED.to_string());
    rpc.set_send_scripts(vec![SendScript::confirmed(905, cut)]);
    capture_logs();
    submit_list(
        &client,
        &cache,
        &bids_first_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named_at(&events[4..]),
        [
            ("Canceled", vid(700), "O-REST".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Accepted", vid(802), "L-B2".to_string()),
        ]
    );
    assert!(client.table().entries.is_empty(), "no entry");
    let signature = tx_signature(&rpc.sent()[0]);
    let errors = errors_holding(&signature);
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].contains("truncated"), "{errors:?}");
    assert_eq!(client.in_flight(), 1, "retained");

    rpc.push_send(Err(crossed_refusal()));
    let next = [
        ladder_order("M-B1", spot, OrderSide::Buy, "54.550"),
        ladder_order("M-A1", spot, OrderSide::Sell, "55.660"),
    ];
    submit_list(&client, &cache, &next, mass_params());
    let events = settled(&client, &mut rx).await;
    assert_eq!(rejected_reasons(&events), [CROSSED; 2]);
    assert_eq!(rpc.sent().len(), 2);

    let resting: Vec<(i64, u8, i64, i64)> = ladder_placed().to_vec();
    script_order_state(&rpc, &primary, 910, 5_010, &resting);
    tokio::time::sleep(3 * PASS).await;
    let (reports, _) = drained_reports(&mut rx);
    let adopted: Vec<(String, Option<String>)> = reports
        .iter()
        .map(|r| {
            let (v, c, ..) = report_shown(r);
            (v, c)
        })
        .collect();
    assert_eq!(
        adopted,
        [
            ("0-801".to_string(), Some("L-B1".to_string())),
            ("0-802".to_string(), Some("L-B2".to_string())),
            ("0-803".to_string(), None),
            ("0-804".to_string(), None),
        ]
    );
}

/// Spec §1.9 Apply: a mass replace that lands with null logs gives no
/// event; its ledger entry is retained, one error, and the table stays.
#[tokio::test]
async fn a_mass_replace_with_null_logs_is_retained_with_no_event() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, vec![])];
    let (client, mut rx, cache) = with_resting_order(&rpc, scripts).await;
    capture_logs();
    submit_list(
        &client,
        &cache,
        &bids_first_ladder("L", spot),
        mass_params(),
    );
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named(&events),
        each("Submitted", &["L-B1", "L-B2", "L-A1", "L-A2"])
    );
    let signature = tx_signature(&rpc.sent()[1]);
    assert_eq!(errors_holding(&signature).len(), 1);
    assert_eq!(client.in_flight(), 1, "retained");
    assert_eq!(client.table().entries, the_resting_entry());
}

/// Spec §1.9 Apply, a held order: a mass cancel of the ledger, applied
/// before the mass replace whose order it took off, names no entry then;
/// at the mass replace's apply that order is `OrderAccepted`, then
/// `OrderCanceled`, and makes no entry. The mass cancel's own target, which
/// the mass replace took off, has no line in it: its
/// `OrderCancelRejected` (spec §1.9 Cancel).
#[tokio::test(start_paused = true)]
async fn a_list_order_a_mass_cancel_took_off_before_the_apply_is_canceled() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let placed = [(801, 0, LADDER_QTY_RAW, 54_555_000_000)];
    let logs = mass_replace_lines(65, 0, &[(VID, 0, QTY_RAW)], &placed, 30);
    let mut late = SendScript::confirmed(TX_SLOT + 1, Vec::new());
    let count = venue_invocations(&logs);
    late.transaction = Seq::of([None, Some((TX_SLOT + 1, None, logs, count))]);
    // Sent just after the mass replace, its first poll between the mass
    // replace's two reads.
    let mass = SendScript::confirmed(TX_SLOT + 2, mass_cancel_logs(&[(801, LADDER_QTY_RAW)]));
    let (client, mut rx, cache) = with_resting_order(&rpc, vec![late, mass]).await;
    let list = [ladder_order("L-B1", spot, OrderSide::Buy, "54.555")];
    submit_list(&client, &cache, &list, mass_params());
    eventually(|| rpc.sent().len() == 2).await;
    client.cancel_all_orders(cancel_all(spot, None)).unwrap();
    let events = settled(&client, &mut rx).await;
    assert_eq!(
        named_at(&events),
        [
            ("Submitted", None, "L-B1".to_string()),
            ("CancelRejected", vid(VID), "O-REST".to_string()),
            ("Canceled", vid(VID), "O-REST".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
            ("Canceled", vid(801), "L-B1".to_string()),
        ]
    );
    assert!(client.table().entries.is_empty());
    assert_eq!(client.in_flight(), 0, "terminal");
}

/// Spec §1.9 Scan: a read taken after a mass replace landed, while its poll
/// has not seen it, differs from the table; the scan applies the mass
/// replace as its ledger entry's role, and the read settles. The poll's
/// later outcome applies nothing again.
#[tokio::test(start_paused = true)]
async fn the_scan_applies_a_mass_replace_before_its_poll_and_its_events_come_once() {
    let spot = spot_id().await;
    let primary = primary_address().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let (client, mut rx, cache) = with_a_cached_order_on_chain(&rpc).await;
    let placed = [(801, 0, LADDER_QTY_RAW, 54_555_000_000)];
    let mut late = SendScript::confirmed(
        905,
        mass_replace_lines(65, 0, &[(700, 0, 60_000_000)], &placed, 5_001),
    );
    let mut status = vec![None; 40];
    status.push(Some(confirmed_status(905, None)));
    late.status = Seq::of(status);
    rpc.set_send_scripts(vec![late]);
    capture_logs();
    let list = [ladder_order("L-B1", spot, OrderSide::Buy, "54.555")];
    submit_list(&client, &cache, &list, mass_params());
    drained_orders(&mut rx);
    eventually(|| rpc.sent().len() == 1).await;
    let signature = tx_signature(&rpc.sent()[0]);
    page(&rpc, &[(&signature, 905)]);
    script_order_state(&rpc, &primary, 910, 5_005, &placed);
    tokio::time::sleep(2 * PASS + A_LITTLE).await;
    assert_eq!(
        named_at(&drained_orders(&mut rx)),
        [
            ("Canceled", vid(700), "O-REST".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
        ]
    );
    assert_eq!(scan_applies().len(), 1);
    assert_eq!(client.table().base[&0], (910, 5_005));
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(client.in_flight(), 0, "terminal");
    assert!(drained_orders(&mut rx).is_empty(), "once");
}

/// Spec §1.9 Apply: a mass replace's tag-17 line naming an order the cache
/// holds open and the table does not is that order's report, `CANCELED`,
/// as a mass cancel's of the ledger.
#[tokio::test]
async fn a_tag_17_line_naming_a_cached_order_that_is_no_entry_sends_its_report() {
    let spot = spot_id().await;
    let rpc = Arc::new(ScriptedRpc::mainnet());
    let removed = [(700, 0, QTY_RAW), (701, 1, QTY_RAW), (705, 1, QTY_RAW)];
    let placed = [(801, 0, LADDER_QTY_RAW, 54_555_000_000)];
    let landed = mass_replace_lines(65, 0, &removed, &placed, 30);
    let scripts = vec![SendScript::confirmed(TX_SLOT + 1, landed)];
    let (client, mut rx, cache) = with_two_resting_orders(&rpc, scripts).await;
    cache_open(&cache, &gtc("O-EXT", spot, OrderSide::Sell), 705);
    let list = [ladder_order("L-B1", spot, OrderSide::Buy, "54.555")];
    submit_list(&client, &cache, &list, mass_params());
    eventually(|| rpc.sent().len() == 3 && client.task_count() == IDLE_TASKS).await;
    let (reports, orders) = drained_reports(&mut rx);
    assert_eq!(
        named_at(&orders[1..]),
        [
            ("Canceled", vid(700), "O-BUY".to_string()),
            ("Canceled", vid(701), "O-SELL".to_string()),
            ("Accepted", vid(801), "L-B1".to_string()),
        ]
    );
    let shown: Vec<_> = reports.iter().map(report_shown).collect();
    assert_eq!(
        shown,
        [(
            "0-705".to_string(),
            Some("O-EXT".to_string()),
            OrderStatus::Canceled,
            "0.100000000".to_string(),
            "0.000000000".to_string()
        )]
    );
}
