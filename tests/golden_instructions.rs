//! Golden instruction encodings vs @deriverse/kit.
//! Fixture: tests/fixtures/goldens.json (kit 1.0.77, offline generation).

use std::str::FromStr;

use solana_pubkey::Pubkey;

use deriverse_nt::common::symbol::ticker_for_mint;
use deriverse_nt::tx::accounts::{InstrMeta, VenueContext, VenueDirectory, VenueToken};
use deriverse_nt::tx::build::{
    price_to_raw, qty_to_raw, quote_ticks, DepositArgs, NewSpotOrderArgs, PackedQuote, QuoteArgs,
    SpotOrderCancelArgs, TxBuilder, MASS_REPLACE_MAX,
};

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

fn builder(ctx: &VenueContext) -> TxBuilder<'_> {
    TxBuilder {
        ctx,
        compute_unit_limit: 400_000,
        compute_unit_price_microlamports: 1_000,
        memo_tag: false,
    }
}

fn assert_ix_matches(ix: &deriverse_nt::tx::build::Instruction, golden: &serde_json::Value) {
    assert_eq!(
        hex::encode(&ix.data),
        golden["data_hex"].as_str().unwrap(),
        "data bytes"
    );
    let want = golden["accounts"].as_array().unwrap();
    assert_eq!(ix.accounts.len(), want.len(), "account count");
    for (i, (got, want)) in ix.accounts.iter().zip(want).enumerate() {
        assert_eq!(got.pubkey, pk(&want["address"]), "account[{i}] address");
        assert_eq!(
            got.is_signer,
            want["signer"].as_bool().unwrap(),
            "account[{i}] signer"
        );
        assert_eq!(
            got.is_writable,
            want["writable"].as_bool().unwrap(),
            "account[{i}] writable"
        );
    }
}

#[test]
fn new_spot_order_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let a = &g["instructions"]["new_spot_order"]["args"];
    let ix = builder(&ctx)
        .new_spot_order_ix(&NewSpotOrderArgs {
            instr_id: 0,
            side: a["side"].as_u64().unwrap() as u8,
            ioc: a["ioc"].as_u64().unwrap() as u8,
            order_type: a["orderType"].as_u64().unwrap() as u8,
            price: a["price"].as_f64().unwrap(),
            qty: a["qty"].as_f64().unwrap(),
            edge_price: a["edgePrice"].as_f64().unwrap(),
        })
        .unwrap();
    assert_ix_matches(&ix, &g["instructions"]["new_spot_order"]);
    // IOC variant (side=ask, ioc=1) — the acceptance-6 shape.
    let a = &g["instructions"]["new_spot_order_ioc"]["args"];
    let ix = builder(&ctx)
        .new_spot_order_ix(&NewSpotOrderArgs {
            instr_id: 0,
            side: a["side"].as_u64().unwrap() as u8,
            ioc: a["ioc"].as_u64().unwrap() as u8,
            order_type: 0,
            price: a["price"].as_f64().unwrap(),
            qty: a["qty"].as_f64().unwrap(),
            edge_price: 0.0,
        })
        .unwrap();
    assert_ix_matches(&ix, &g["instructions"]["new_spot_order_ioc"]);
}

#[test]
fn new_spot_order_mixed_bid_ioc_matches_kit() {
    // Mixed control: side=0 WITH ioc=1 decorrelates the side and
    // ioc bytes, which the base (0,0) and ioc (1,1) goldens leave coupled.
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let a = &g["instructions"]["new_spot_order_mixed"]["args"];
    let ix = builder(&ctx)
        .new_spot_order_ix(&NewSpotOrderArgs {
            instr_id: 0,
            side: a["side"].as_u64().unwrap() as u8,
            ioc: a["ioc"].as_u64().unwrap() as u8,
            order_type: a["orderType"].as_u64().unwrap() as u8,
            price: a["price"].as_f64().unwrap(),
            qty: a["qty"].as_f64().unwrap(),
            edge_price: a["edgePrice"].as_f64().unwrap(),
        })
        .unwrap();
    assert_ix_matches(&ix, &g["instructions"]["new_spot_order_mixed"]);
}

#[test]
fn spot_order_cancel_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let ix = builder(&ctx)
        .spot_order_cancel_ix(&SpotOrderCancelArgs {
            instr_id: 0,
            side: 0,
            order_id: 987_654_321_012_345,
        })
        .unwrap();
    assert_ix_matches(&ix, &g["instructions"]["spot_order_cancel"]);
}

#[test]
fn spot_mass_cancel_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let ix = builder(&ctx).spot_mass_cancel_ix(0).unwrap();
    assert_ix_matches(&ix, &g["instructions"]["spot_mass_cancel"]);
}

/// A quote of the fixture's instrument 0 (asset 9 decimals), in display units.
fn quote(side: u8, price: f64, qty: f64, old_id: i64) -> QuoteArgs {
    QuoteArgs {
        side,
        price_raw: price_to_raw(price),
        qty_raw: qty_to_raw(qty, 9),
        old_id,
    }
}

/// The mask a replace's data carries at bytes 4–5.
fn mask_of(data: &[u8]) -> u16 {
    u16::from_le_bytes([data[4], data[5]])
}

#[test]
fn spot_quotes_replace_matches_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let golden = &g["instructions"]["spot_quotes_replace"];
    let a = &golden["args"];
    // The kit's defaults are the adapter's: bump unset (0), bail set.
    assert!(a["bump"].is_null());
    assert_eq!(a["bailOnOrderNotFound"], true);
    let quotes: Vec<QuoteArgs> = a["orders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| {
            quote(
                o["side"].as_u64().unwrap() as u8,
                o["newPrice"].as_f64().unwrap(),
                o["newQty"].as_f64().unwrap(),
                o["oldId"].as_i64().unwrap(),
            )
        })
        .collect();
    let ix = builder(&ctx)
        .spot_quotes_replace_ix(
            a["instrId"].as_u64().unwrap() as u32,
            a["orderType"].as_u64().unwrap() as u8,
            &quotes,
        )
        .unwrap();
    assert_ix_matches(&ix, golden);
}

/// The data read back through drv-models' own types: the head
/// (`SpotQuotesReplaceData`), the mask's count and sides (`QuoteMask`), one
/// `QuoteOrder` per quote, for one quote and for two.
#[test]
fn spot_quotes_replace_bytes_read_back_through_the_drv_models_layout() {
    use drv_models::instruction_data::SpotQuotesReplaceData;
    use drv_models::state::types::quote_status::QuoteOrder;
    use drv_models::state::types::OrderSide;
    let g = goldens();
    let mut ctx = fixture_ctx(&g);
    // A second instrument, so that `instr_id` is not 0 on the wire.
    let mut seven = ctx.dir.instruments[&0].clone();
    seven.instr_id = 7;
    ctx.dir.instruments.insert(7, seven);
    for quotes in [
        vec![quote(1, 152.25, 0.033, 987_654_321_012_345)],
        vec![
            quote(0, 57.14, 100.0, 171_173_820),
            quote(1, 58.36, 0.02, 171_173_821),
        ],
    ] {
        let ix = builder(&ctx).spot_quotes_replace_ix(7, 3, &quotes).unwrap();
        assert_eq!(ix.data.len(), 16 + 24 * quotes.len());
        let head: SpotQuotesReplaceData = bytemuck::pod_read_unaligned(&ix.data[..16]);
        assert_eq!(
            (
                head.tag,
                head.bump,
                head.order_type,
                head.bail_on_order_not_found,
                head.padding_u16,
                head.instr_id.0,
                head.padding_u32
            ),
            (34, 0, 3, 1, 0, 7, 0)
        );
        assert_eq!(usize::from(head.mask.amount()), quotes.len());
        for (i, q) in quotes.iter().enumerate() {
            let side = if q.side == 1 {
                OrderSide::Ask
            } else {
                OrderSide::Bid
            };
            assert_eq!(head.mask.quote_side(i), side, "quote {i}");
            let order: QuoteOrder =
                bytemuck::pod_read_unaligned(&ix.data[16 + 24 * i..16 + 24 * (i + 1)]);
            assert_eq!(
                (order.new_price, order.new_qty.value, order.old_id),
                (q.price_raw, q.qty_raw, q.old_id),
                "quote {i}"
            );
        }
    }
}

/// Mainnet transaction `2CzPDVyx…` (stored whole under
/// `fixtures/mainnet_tx/`): a replace of a bid 57.14 × 100 for order
/// 171173820 and an ask 58.36 × 100 for order 171173821, order type 0, on
/// instrument 0. Its data equals ours in every byte but `bump` (byte 1).
#[test]
fn spot_quotes_replace_equals_a_mainnet_replace_but_its_bump() {
    let signature =
        "2CzPDVyxTvWFqc4xP7DEryYTazqswYTV7jfqa2XuT2AdwGEh2Vo2bUrAUsSmJwaL4uib9jPxvDzRR8Zbh7ErufNc";
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/mainnet_tx");
    let reply: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(format!("{dir}/{signature}.json")).expect("fixture"),
    )
    .expect("reply json");
    assert!(reply["result"]["meta"]["err"].is_null());
    let message = &reply["result"]["transaction"]["message"];
    let keys = message["accountKeys"].as_array().unwrap();
    let venue: Vec<_> = message["instructions"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|ix| {
            keys[ix["programIdIndex"].as_u64().unwrap() as usize]
                == deriverse_nt::common::consts::PROGRAM_ID
        })
        .collect();
    assert_eq!(venue.len(), 1);
    let sent = bs58::decode(venue[0]["data"].as_str().unwrap())
        .into_vec()
        .unwrap();

    let g = goldens();
    let ctx = fixture_ctx(&g);
    let quotes = [
        quote(0, 57.14, 100.0, 171_173_820),
        quote(1, 58.36, 100.0, 171_173_821),
    ];
    let ix = builder(&ctx).spot_quotes_replace_ix(0, 0, &quotes).unwrap();
    assert_eq!(ix.data.len(), sent.len());
    assert_eq!((ix.data[1], sent[1]), (0, 19), "bump: ours, the sender's");
    let but_bump = |d: &[u8]| [&d[..1], &d[2..]].concat();
    assert_eq!(
        hex::encode(but_bump(&ix.data)),
        hex::encode(but_bump(&sent))
    );
    assert_eq!(
        ix.accounts.len(),
        venue[0]["accounts"].as_array().unwrap().len()
    );
}

/// Quote `i`'s side is bit `4 + i` (1 = ask), above the count in bits 0–3.
#[test]
fn spot_quotes_replace_mask_carries_each_side_above_the_count() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    for (sides, mask) in [
        (&[1u8][..], 0x0011u16),
        (&[1, 0], 0x0012),
        (&[0, 1], 0x0022),
        (&[1, 1], 0x0032),
        (&[0, 0], 0x0002),
    ] {
        let quotes: Vec<QuoteArgs> = sides.iter().map(|s| quote(*s, 150.0, 0.02, 1)).collect();
        let ix = builder(&ctx).spot_quotes_replace_ix(0, 0, &quotes).unwrap();
        assert_eq!(mask_of(&ix.data), mask, "{sides:?}");
    }
}

/// 1 to 12 quotes, each of side 0 or 1; anything else is `Err` (drv-models'
/// `QuoteMask::new` panics past 12).
#[test]
fn spot_quotes_replace_takes_1_to_12_quotes_of_side_0_or_1() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    let alternating = |n: i64| -> Vec<QuoteArgs> {
        (0..n)
            .map(|i| quote((i % 2) as u8, 150.0, 0.02, i + 1))
            .collect()
    };
    let twelve = b.spot_quotes_replace_ix(0, 0, &alternating(12)).unwrap();
    assert_eq!(twelve.data.len(), 16 + 24 * 12);
    assert_eq!(mask_of(&twelve.data), 12 | (0b1010_1010_1010 << 4));
    assert!(b.spot_quotes_replace_ix(0, 0, &[]).is_err());
    assert!(b.spot_quotes_replace_ix(0, 0, &alternating(13)).is_err());
    assert!(b
        .spot_quotes_replace_ix(0, 0, &[quote(2, 150.0, 0.02, 1)])
        .is_err());
}

#[test]
fn spot_quotes_replace_accounts_are_new_spot_order_s() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    let replace = b
        .spot_quotes_replace_ix(0, 0, &[quote(0, 150.0, 0.02, 1)])
        .unwrap();
    let order = b
        .new_spot_order_ix_raw(
            &NewSpotOrderArgs {
                instr_id: 0,
                side: 0,
                ioc: 0,
                order_type: 0,
                price: 150.0,
                qty: 0.02,
                edge_price: 0.0,
            },
            price_to_raw(150.0),
            qty_to_raw(0.02, 9),
        )
        .unwrap();
    assert_eq!(replace.program_id, order.program_id);
    assert_eq!(replace.accounts.len(), 14);
    assert_eq!(replace.accounts, order.accounts);
}

fn packed(side: u8, price_raw: i64, qty_raw: i64) -> PackedQuote {
    PackedQuote {
        side,
        price_raw,
        qty_raw,
    }
}

/// Two bids then two asks on instrument 0, 0.02 each.
fn four_quotes() -> Vec<PackedQuote> {
    vec![
        packed(0, 54_555_000_000, 20_000_000),
        packed(0, 54_445_000_000, 20_000_000),
        packed(1, 55_665_000_000, 20_000_000),
        packed(1, 55_775_000_000, 20_000_000),
    ]
}

/// The bytes the venue accepted by unsigned simulation: ticks 5_000_000 and
/// 20_000_000, sides bits 2 and 3.
#[test]
fn spot_mass_replace_equals_the_bytes_a_simulation_sent() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let ix = builder(&ctx)
        .spot_mass_replace_ix(0, &four_quotes())
        .unwrap();
    assert_eq!(ix.data.len(), 64);
    assert_eq!(
        hex::encode(&ix.data),
        "580003010c0000000000000004000000404b4c0000000000002d3101000000009f2a000001000000892a0000010000007d2b000001000000932b000001000000"
    );
}

#[test]
fn spot_mass_replace_one_ask_packs_one_and_one() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let ix = builder(&ctx)
        .spot_mass_replace_ix(0, &[packed(1, 55_665_000_000, 660_398_400)])
        .unwrap();
    assert_eq!(ix.data.len(), 40);
    assert_eq!(
        hex::encode(&ix.data),
        "58000301010000000000000001000000407ee4f50c00000040e15c27000000000100000001000000"
    );
}

/// 32 quotes, 20 bids then 12 asks, read back through drv-models' own
/// types: the head (`SpotQuotesReplaceDataV2`), its flags and sides, one
/// `QuoteOrderPacked` per quote, each times its tick equal to the input.
#[test]
fn spot_mass_replace_bytes_read_back_through_the_drv_models_layout() {
    use drv_models::instruction_data::SpotQuotesReplaceDataV2;
    use drv_models::state::types::quote_status_v2::{QuoteOrderPacked, QuotesFlag};
    use drv_models::state::types::OrderSide;
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let quotes: Vec<PackedQuote> = (0..32i64)
        .map(|i| {
            let side = u8::from(i >= 20);
            packed(side, 50_000_000_000 + i * 5_000_000, (i + 1) * 10_000_000)
        })
        .collect();
    assert_eq!(quotes.len(), MASS_REPLACE_MAX);
    let ix = builder(&ctx).spot_mass_replace_ix(0, &quotes).unwrap();
    assert_eq!(ix.data.len(), 32 + 8 * 32);
    let head: SpotQuotesReplaceDataV2 = bytemuck::pod_read_unaligned(&ix.data[..32]);
    assert_eq!(
        (
            head.tag,
            head.bump,
            head.order_type,
            head.instr_id.0,
            head.quotes_amount,
            head.padding_u8,
            head.padding_u16
        ),
        (88, 0, 3, 0, 32, 0, 0)
    );
    assert!(head.config.get_flag(QuotesFlag::MassCancel));
    assert!(!head.config.get_flag(QuotesFlag::BailOnOrderNotFound));
    let sides: Vec<OrderSide> = head.quote_sides_iter().map(|e| e.quote_side).collect();
    let want: Vec<OrderSide> = quotes
        .iter()
        .map(|q| {
            if q.side == 1 {
                OrderSide::Ask
            } else {
                OrderSide::Bid
            }
        })
        .collect();
    assert_eq!(sides, want);
    for (i, q) in quotes.iter().enumerate() {
        let order: QuoteOrderPacked =
            bytemuck::pod_read_unaligned(&ix.data[32 + 8 * i..32 + 8 * (i + 1)]);
        assert_eq!(
            (
                i64::from(order.price) * head.price_tick,
                i64::from(order.qty) * head.qty_tick
            ),
            (q.price_raw, q.qty_raw),
            "quote {i}"
        );
    }
}

#[test]
fn spot_mass_replace_takes_1_to_32_quotes_of_side_0_or_1() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    let alternating = |n: i64| -> Vec<PackedQuote> {
        (0..n)
            .map(|i| packed((i % 2) as u8, 55_000_000_000, 20_000_000))
            .collect()
    };
    assert!(b.spot_mass_replace_ix(0, &[]).is_err());
    assert!(b.spot_mass_replace_ix(0, &alternating(33)).is_err());
    assert!(b
        .spot_mass_replace_ix(0, &[packed(2, 55_000_000_000, 20_000_000)])
        .is_err());
    assert!(b.spot_mass_replace_ix(7, &alternating(1)).is_err());
    assert!(b.spot_mass_replace_ix(0, &alternating(1)).is_ok());
    let thirty_two = b.spot_mass_replace_ix(0, &alternating(32)).unwrap();
    assert_eq!(thirty_two.data.len(), 32 + 8 * 32);
}

/// A partial replace is the mass replace's instruction without its
/// `MassCancel` flag, then one little-endian `i64` per quote: the venue order
/// id it takes off, 0 for none.
#[test]
fn spot_partial_replace_is_the_mass_replace_unflagged_with_the_old_ids_after_the_quotes() {
    use drv_models::instruction_data::SpotQuotesReplaceDataV2;
    use drv_models::state::types::quote_status_v2::QuotesFlag;
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    let mass = b.spot_mass_replace_ix(0, &four_quotes()).unwrap();
    let old_ids = [700_i64, 0, 701, 0];
    let partial = b
        .spot_partial_replace_ix(0, &four_quotes(), &old_ids)
        .unwrap();
    assert_eq!(partial.program_id, mass.program_id);
    assert_eq!(partial.accounts, mass.accounts);
    assert_eq!(partial.data.len(), 64 + 4 * 8);
    let head: SpotQuotesReplaceDataV2 = bytemuck::pod_read_unaligned(&partial.data[..32]);
    assert!(!head.config.get_flag(QuotesFlag::MassCancel));
    assert!(!head.config.get_flag(QuotesFlag::BailOnOrderNotFound));
    // Byte 3 is the flags'; every other byte up to the ids is the same.
    let mut unflagged = mass.data.clone();
    unflagged[3] = 0;
    assert_eq!(partial.data[..64], unflagged[..]);
    let (ids, rest) = partial.data[64..].as_chunks::<8>();
    let ids: Vec<i64> = ids.iter().map(|id| i64::from_le_bytes(*id)).collect();
    assert_eq!((ids.as_slice(), rest), (&old_ids[..], &[][..]));
}

#[test]
fn spot_partial_replace_takes_one_old_id_per_quote() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    assert!(b
        .spot_partial_replace_ix(0, &four_quotes(), &[700, 0, 701])
        .is_err());
    assert!(b
        .spot_partial_replace_ix(0, &four_quotes(), &[700, 0, 701, 0, 0])
        .is_err());
    assert!(b.spot_partial_replace_ix(0, &[], &[]).is_err());
}

#[test]
fn spot_mass_replace_accounts_are_new_spot_order_s() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    let replace = b.spot_mass_replace_ix(0, &four_quotes()).unwrap();
    let order = b
        .new_spot_order_ix_raw(
            &NewSpotOrderArgs {
                instr_id: 0,
                side: 0,
                ioc: 0,
                order_type: 0,
                price: 150.0,
                qty: 0.02,
                edge_price: 0.0,
            },
            price_to_raw(150.0),
            qty_to_raw(0.02, 9),
        )
        .unwrap();
    assert_eq!(replace.program_id, order.program_id);
    assert_eq!(replace.accounts.len(), 14);
    assert_eq!(replace.accounts, order.accounts);
}

#[test]
fn quote_ticks_are_the_gcds_and_carry_each_quotient_in_u32() {
    assert_eq!(quote_ticks(&four_quotes()), Some((5_000_000, 20_000_000)));
    assert_eq!(
        quote_ticks(&[packed(1, 55_665_000_000, 660_398_400)]),
        Some((55_665_000_000, 660_398_400))
    );
    // gcd 1: the quotient 54_875_000_001 does not fit in u32.
    assert_eq!(
        quote_ticks(&[
            packed(0, 54_875_000_001, 20_000_000),
            packed(0, 54_875_000_000, 20_000_000)
        ]),
        None
    );
    assert_eq!(
        quote_ticks(&[packed(0, 0, 20_000_000), packed(1, 0, 20_000_000)]),
        None
    );
    assert_eq!(
        quote_ticks(&[
            packed(0, -5_000_000, 20_000_000),
            packed(1, 5_000_000, 20_000_000)
        ]),
        None
    );
    let mut odd_qty = four_quotes();
    odd_qty[0].qty_raw = 20_000_001;
    assert_eq!(quote_ticks(&odd_qty), Some((5_000_000, 1)));
    assert_eq!(quote_ticks(&[]), None);
}

#[test]
fn deposit_both_branches_match_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let lut_slot = g["pda"]["lut_slot"].as_u64().unwrap() as u32;
    let existing = builder(&ctx)
        .deposit_ix(&DepositArgs {
            token_id: 2,
            amount: 10.0,
            deposit_all: false,
            exists: true,
            lut_slot: 0,
            custom_id: 0,
        })
        .unwrap();
    assert_ix_matches(&existing, &g["instructions"]["deposit_exists"]);
    let first = builder(&ctx)
        .deposit_ix(&DepositArgs {
            token_id: 2,
            amount: 10.0,
            deposit_all: false,
            exists: false,
            lut_slot,
            custom_id: 0,
        })
        .unwrap();
    assert_ix_matches(&first, &g["instructions"]["deposit_first"]);
}

#[test]
fn perp_data_bytes_match_kit() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let b = builder(&ctx);
    assert_eq!(
        hex::encode(
            b.new_perp_order_data(0, 0, 0, 5, 0, 152.25, 0.033, 0.0)
                .unwrap()
        ),
        g["instructions"]["new_perp_order"]["data_hex"]
            .as_str()
            .unwrap()
    );
    assert_eq!(
        hex::encode(b.perp_order_cancel_data(0, 0, 987_654_321_012_345)),
        g["instructions"]["perp_order_cancel"]["data_hex"]
            .as_str()
            .unwrap()
    );
    assert_eq!(
        hex::encode(b.perp_mass_cancel_data(0)),
        g["instructions"]["perp_mass_cancel"]["data_hex"]
            .as_str()
            .unwrap()
    );
}

#[test]
fn negative_control_perturbed_field_changes_bytes() {
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let base = NewSpotOrderArgs {
        instr_id: 0,
        side: 0,
        ioc: 0,
        order_type: 0,
        price: 152.25,
        qty: 0.033,
        edge_price: 0.0,
    };
    let golden_hex = g["instructions"]["new_spot_order"]["data_hex"]
        .as_str()
        .unwrap();
    for perturbed in [
        NewSpotOrderArgs {
            price: 152.26,
            ..base.clone()
        },
        NewSpotOrderArgs {
            qty: 0.034,
            ..base.clone()
        },
        NewSpotOrderArgs {
            side: 1,
            ..base.clone()
        },
        NewSpotOrderArgs {
            ioc: 1,
            ..base.clone()
        },
    ] {
        let ix = builder(&ctx).new_spot_order_ix(&perturbed).unwrap();
        assert_ne!(
            hex::encode(&ix.data),
            golden_hex,
            "perturbation must change bytes"
        );
    }
}

#[test]
fn scaling_layer_is_kit_identical() {
    // §1.4 scaling split, covered explicitly: prices ×DF with round;
    // order qty ×10^asset_decs; deposit amount ×10^token_decs.
    assert_eq!(price_to_raw(152.25), 152_250_000_000);
    assert_eq!(qty_to_raw(0.033, 9), 33_000_000);
    assert_eq!(qty_to_raw(10.0, 6), 10_000_000);
    // Round (not floor): kit Math.round.
    assert_eq!(price_to_raw(0.000_000_001_5), 2);
    // NT Quantity threads through the same layer.
    let q = nautilus_model::types::Quantity::new(0.033, 9);
    assert_eq!(qty_to_raw(q.as_f64(), 9), 33_000_000);
}

/// The wire amount from the raw entry point is the integer
/// VERBATIM; the display-float path rounds up 1 raw unit at this magnitude
/// (an oversell for a balance-derived close — the venue rejects, never
/// clamps).
#[test]
fn raw_qty_entry_encodes_wire_exact_where_float_path_overshoots() {
    use drv_models::instruction_data::NewSpotOrderData;
    let g = goldens();
    let ctx = fixture_ctx(&g);
    let qty_raw = 9_007_199_254_000_000_i64;
    let args = NewSpotOrderArgs {
        instr_id: 0,
        side: 1,
        ioc: 1,
        order_type: 0,
        price: 100.0,
        qty: qty_raw as f64 / 1e9, // display value (fixture instr 0: 9 decs)
        edge_price: 0.0,
    };
    let price_raw = 9_007_199_254_740_993_i64; // 2^53 + 1: no f64 holds it
    let ix = builder(&ctx)
        .new_spot_order_ix_raw(&args, price_raw, qty_raw)
        .unwrap();
    let data: NewSpotOrderData = bytemuck::pod_read_unaligned(&ix.data);
    assert_eq!(
        (data.price, data.amount.value),
        (price_raw, qty_raw),
        "raw path must encode verbatim"
    );
    let ix_float = builder(&ctx).new_spot_order_ix(&args).unwrap();
    let data_float: NewSpotOrderData = bytemuck::pod_read_unaligned(&ix_float.data);
    assert_eq!(
        data_float.amount.value,
        qty_raw + 1,
        "display-float round-trip overshoots here — the reason the raw path exists"
    );
}
