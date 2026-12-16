//! build_signed_tx byte-exactness vs kit-signed transactions (spec §2.3):
//! identical (keypair, blockhash, order) tuples, dummy key, offline.

use std::str::FromStr;

use base64::Engine as _;
use ed25519_dalek::SigningKey;
use solana_pubkey::Pubkey;

use deriverse_nt::common::consts::{MEMO_PROGRAM_ID, MEMO_TEXT};
use deriverse_nt::common::symbol::ticker_for_mint;
use deriverse_nt::tx::accounts::{InstrMeta, VenueContext, VenueDirectory, VenueToken};
use deriverse_nt::tx::build::{
    DepositArgs, NewSpotOrderArgs, PackedQuote, ResolvedLut, SpotOrderCancelArgs, TxBuilder,
};

// goldens() / pk() / fixture_ctx(): copied VERBATIM from
// tests/golden_instructions.rs (same task) — integration tests are separate
// crates, and deliberate duplication keeps each file self-contained.

fn goldens() -> serde_json::Value {
    serde_json::from_str(include_str!("fixtures/goldens.json")).expect("goldens.json")
}

fn pk(v: &serde_json::Value) -> Pubkey {
    Pubkey::from_str(v.as_str().expect("str")).expect("pubkey")
}

/// VenueContext with EXACTLY the fixture's synthetic directory values, so
/// builder output is byte-comparable to the kit builders' output.
fn fixture_ctx(g: &serde_json::Value) -> VenueContext {
    let program_id = pk(&g["program_id"]);
    let version = g["version"].as_u64().unwrap() as u32;
    let mut tokens = std::collections::BTreeMap::new();
    for t in g["directory"]["tokens"].as_array().unwrap() {
        let id = t["id"].as_u64().unwrap() as u32;
        let mask = t["mask"].as_u64().unwrap() as u32;
        tokens.insert(
            id,
            VenueToken {
                id,
                mint: pk(&t["mint"]),
                ticker: ticker_for_mint(t["mint"].as_str().unwrap()),
                vault: pk(&t["vault"]),
                decimals: mask & 0xff,
                token2022: mask & 0x8000_0000 != 0,
            },
        );
    }
    let ih = &g["directory"]["instr"];
    let mut instruments = std::collections::BTreeMap::new();
    instruments.insert(
        0,
        InstrMeta {
            instr_id: 0,
            account: pk(&g["pda"]["root_account"]), // unused by builders; any valid key
            asset_token_id: ih["assetTokenId"].as_u64().unwrap() as u32,
            crncy_token_id: ih["crncyTokenId"].as_u64().unwrap() as u32,
            asset_decs: 9, // fixture token 1 mask
            crncy_decs: 6, // fixture token 2 mask
            maps_address: pk(&ih["mapsAddress"]),
            lut_address: pk(&ih["lutAddress"]),
        },
    );
    let dir = VenueDirectory {
        program_id,
        version,
        drvs_authority: pk(&g["pda"]["drvs_authority"]),
        root_account: pk(&g["pda"]["root_account"]),
        community_account: pk(&g["pda"]["community_account"]),
        tokens,
        instruments,
    };
    VenueContext::new(dir, pk(&g["signer_pubkey"]))
}

fn dummy_key(g: &serde_json::Value) -> SigningKey {
    let seed_byte = g["signer_seed_byte"].as_u64().unwrap() as u8;
    let key = SigningKey::from_bytes(&[seed_byte; 32]);
    // The dummy pubkey must equal the kit signer's — proves seed→key parity.
    assert_eq!(
        Pubkey::new_from_array(key.verifying_key().to_bytes()).to_string(),
        g["signer_pubkey"].as_str().unwrap()
    );
    key
}

fn fixture_lut(g: &serde_json::Value) -> ResolvedLut {
    ResolvedLut {
        address: pk(&g["lut"]["address"]),
        addresses: g["lut"]["addresses"]
            .as_array()
            .unwrap()
            .iter()
            .map(pk)
            .collect(),
    }
}

fn assert_signed_matches(
    tx: &deriverse_nt::tx::build::VersionedTransaction,
    golden: &serde_json::Value,
) {
    let want_msg = base64::engine::general_purpose::STANDARD
        .decode(golden["message_b64"].as_str().unwrap())
        .unwrap();
    if tx.message != want_msg {
        // Precise failure localization before the byte assert.
        eprintln!(
            "our message ({} B): {}",
            tx.message.len(),
            hex::encode(&tx.message)
        );
        eprintln!(
            "kit message ({} B): {}",
            want_msg.len(),
            hex::encode(&want_msg)
        );
    }
    assert_eq!(tx.message, want_msg, "unsigned message bytes");
    assert_eq!(
        tx.base64(),
        golden["tx_b64"].as_str().unwrap(),
        "signed wire tx"
    );
    assert_eq!(
        tx.signature_base58(),
        golden["signature_b58"].as_str().unwrap(),
        "signature"
    );
}

#[test]
fn signed_new_spot_order_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = TxBuilder {
        ctx: &ctx,
        compute_unit_limit: g["compute_unit_limit"].as_u64().unwrap() as u32,
        compute_unit_price_microlamports: g["compute_unit_price_microlamports"].as_u64().unwrap(),
        memo_tag: false,
    };
    let ix = b
        .new_spot_order_ix(&NewSpotOrderArgs {
            instr_id: 0,
            side: 0,
            ioc: 0,
            order_type: 0,
            price: 152.25,
            qty: 0.033,
            edge_price: 0.0,
        })
        .unwrap();
    let tx = b
        .build_signed_tx(
            &[ix],
            &dummy_key(&g),
            g["blockhash"].as_str().unwrap(),
            &[fixture_lut(&g)],
        )
        .unwrap();
    assert_signed_matches(&tx, &g["signed_txs"]["new_spot_order"]);
}

#[test]
fn signed_spot_order_cancel_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = TxBuilder {
        ctx: &ctx,
        compute_unit_limit: g["compute_unit_limit"].as_u64().unwrap() as u32,
        compute_unit_price_microlamports: g["compute_unit_price_microlamports"].as_u64().unwrap(),
        memo_tag: false,
    };
    let ix = b
        .spot_order_cancel_ix(&SpotOrderCancelArgs {
            instr_id: 0,
            side: 0,
            order_id: 987_654_321_012_345,
        })
        .unwrap();
    let tx = b
        .build_signed_tx(
            &[ix],
            &dummy_key(&g),
            g["blockhash"].as_str().unwrap(),
            &[fixture_lut(&g)],
        )
        .unwrap();
    assert_signed_matches(&tx, &g["signed_txs"]["spot_order_cancel"]);
}

#[test]
fn signed_spot_mass_cancel_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = TxBuilder {
        ctx: &ctx,
        compute_unit_limit: g["compute_unit_limit"].as_u64().unwrap() as u32,
        compute_unit_price_microlamports: g["compute_unit_price_microlamports"].as_u64().unwrap(),
        memo_tag: false,
    };
    let ix = b.spot_mass_cancel_ix(0).unwrap();
    let tx = b
        .build_signed_tx(
            &[ix],
            &dummy_key(&g),
            g["blockhash"].as_str().unwrap(),
            &[fixture_lut(&g)],
        )
        .unwrap();
    assert_signed_matches(&tx, &g["signed_txs"]["spot_mass_cancel"]);
}

/// A compact-u16 of a v0 message at `at`, which moves past it.
fn shortvec(message: &[u8], at: &mut usize) -> usize {
    let (mut value, mut shift) = (0usize, 0);
    loop {
        let byte = message[*at];
        *at += 1;
        value |= usize::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
        shift += 7;
    }
}

/// The instructions of a v0 message whose programs are static keys: each
/// as (program, number of accounts, data).
fn instructions(message: &[u8]) -> Vec<(Pubkey, usize, Vec<u8>)> {
    assert_eq!(message[0], 0x80, "v0 message prefix");
    let mut at = 4; // the prefix and the three header bytes
    let keys: Vec<Pubkey> = (0..shortvec(message, &mut at))
        .map(|_| {
            at += 32;
            Pubkey::new_from_array(message[at - 32..at].try_into().unwrap())
        })
        .collect();
    at += 32; // the blockhash
    (0..shortvec(message, &mut at))
        .map(|_| {
            let program = keys[usize::from(message[at])];
            at += 1;
            let accounts = shortvec(message, &mut at);
            at += accounts;
            let len = shortvec(message, &mut at);
            at += len;
            (program, accounts, message[at - len..at].to_vec())
        })
        .collect()
}

/// Spec §1.6 step 1: with `memo_tag`, one SPL Memo instruction follows the
/// venue instruction: no account, data = `MEMO_TEXT`. The instructions
/// before it are those of the transaction built without it, which is the
/// kit's (`signed_new_spot_order_matches_kit`).
#[test]
fn a_transaction_with_memo_tag_carries_the_memo_after_the_venue_instruction() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let build = |memo_tag| {
        let b = TxBuilder {
            ctx: &ctx,
            compute_unit_limit: g["compute_unit_limit"].as_u64().unwrap() as u32,
            compute_unit_price_microlamports: g["compute_unit_price_microlamports"]
                .as_u64()
                .unwrap(),
            memo_tag,
        };
        let ix = b
            .new_spot_order_ix(&NewSpotOrderArgs {
                instr_id: 0,
                side: 0,
                ioc: 0,
                order_type: 0,
                price: 152.25,
                qty: 0.033,
                edge_price: 0.0,
            })
            .unwrap();
        b.build_signed_tx(
            &[ix],
            &dummy_key(&g),
            g["blockhash"].as_str().unwrap(),
            &[fixture_lut(&g)],
        )
        .unwrap()
    };
    let plain = build(false);
    assert_signed_matches(&plain, &g["signed_txs"]["new_spot_order"]);
    let plain = instructions(&plain.message);
    let tagged = instructions(&build(true).message);
    assert_eq!(plain.len(), 3);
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
    assert_eq!(MEMO_TEXT, concat!("drv-nt/", env!("CARGO_PKG_VERSION")));
}

#[test]
fn signed_first_deposit_matches_kit_no_lut() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = TxBuilder {
        ctx: &ctx,
        compute_unit_limit: g["compute_unit_limit"].as_u64().unwrap() as u32,
        compute_unit_price_microlamports: g["compute_unit_price_microlamports"].as_u64().unwrap(),
        memo_tag: false,
    };
    let lut_slot = g["pda"]["lut_slot"].as_u64().unwrap() as u32;
    let ix = b
        .deposit_ix(&DepositArgs {
            token_id: 2,
            amount: 10.0,
            deposit_all: false,
            exists: false,
            lut_slot,
            custom_id: 0,
        })
        .unwrap();
    let tx = b
        .build_signed_tx(&[ix], &dummy_key(&g), g["blockhash"].as_str().unwrap(), &[])
        .unwrap();
    assert_signed_matches(&tx, &g["signed_txs"]["deposit_first"]);
}

/// `build_unsigned_tx` compiles the message `build_signed_tx` signs, for
/// the context signer, and carries 64 zero bytes as its signature.
#[test]
fn the_unsigned_transaction_is_the_signed_one_but_its_signature() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    for memo_tag in [false, true] {
        let b = TxBuilder {
            ctx: &ctx,
            compute_unit_limit: g["compute_unit_limit"].as_u64().unwrap() as u32,
            compute_unit_price_microlamports: g["compute_unit_price_microlamports"]
                .as_u64()
                .unwrap(),
            memo_tag,
        };
        let ix = b
            .spot_mass_replace_ix(
                0,
                &[
                    PackedQuote {
                        side: 0,
                        price_raw: 54_555_000_000,
                        qty_raw: 20_000_000,
                    },
                    PackedQuote {
                        side: 1,
                        price_raw: 55_665_000_000,
                        qty_raw: 20_000_000,
                    },
                ],
            )
            .unwrap();
        let blockhash = g["blockhash"].as_str().unwrap();
        let luts = [fixture_lut(&g)];
        let signed = b
            .build_signed_tx(std::slice::from_ref(&ix), &dummy_key(&g), blockhash, &luts)
            .unwrap();
        let unsigned = b.build_unsigned_tx(&[ix], blockhash, &luts).unwrap();
        assert_eq!(unsigned.message, signed.message, "memo_tag {memo_tag}");
        assert_eq!(unsigned.signatures, vec![[0u8; 64]], "memo_tag {memo_tag}");
    }
}
