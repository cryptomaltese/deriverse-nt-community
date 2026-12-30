//! Instruction builders (port of kit `spot-instructions.ts` /
//! `instructions.ts` account-meta tables, referral/private-mode branches
//! OFF) + hand-rolled v0 message compile/sign (reference kit-example
//! `lib/transactions.ts`; ordering semantics ported from @solana/kit's
//! compiler and BYTE-GATED by tests/golden_signed_tx.rs — if the goldens
//! disagree, the goldens win and this compiler changes).

use std::str::FromStr;

use anyhow::Context;
use base64::Engine as _;
use ed25519_dalek::{Signer as _, SigningKey};
use solana_pubkey::Pubkey;

use drv_models::instruction_data::{
    DepositData, NewPerpOrderData, NewSpotOrderData, PerpMassCancelData, PerpOrderCancelData,
    SpotMassCancelData, SpotOrderCancelData, SpotQuotesReplaceData, SpotQuotesReplaceDataV2,
};
use drv_models::new_types::instrument::InstrId;
// At the pinned tag v0.2.84 AccountType lives under
// the `account_type` submodule (types.rs:77/:118); CappedI64 is top-level.
use drv_models::state::types::account_type::AccountType;
use drv_models::state::types::quote_status::{QuoteMask, QuoteOrder, MAX_QUOTE_ORDERS};
use drv_models::state::types::quote_status_v2::{
    QuoteOrderPacked, QuoteSides, QuotesConfig, QuotesFlag, MAX_QUOTE_ORDERS as MAX_QUOTE_ORDERS_V2,
};
use drv_models::state::types::CappedI64;

use crate::common::consts::{
    ADDRESS_LOOKUP_TABLE_PROGRAM, COMPUTE_BUDGET_PROGRAM, DF, MEMO_PROGRAM_ID, MEMO_TEXT,
    SYSTEM_PROGRAM, TOKEN_2022_PROGRAM, TOKEN_PROGRAM,
};
use crate::tx::accounts::{
    associated_token_address, instr_account_by_tag, lookup_table_address, program_token_account,
    spot_client_infos_address, VenueContext,
};

// ── Wire scaling (kit: Math.round(price*DF), Math.round(qty*10^decs)) ──

#[must_use]
pub fn price_to_raw(px: f64) -> i64 {
    (px * DF as f64).round() as i64
}

#[must_use]
pub fn qty_to_raw(qty: f64, decs: u32) -> i64 {
    (qty * 10f64.powi(decs as i32)).round() as i64
}

/// Admitted domain bound for `snap_qty_to_step_raw` (2^51 raw units): the
/// round-trip-safe magnitude under which a clean multiple's representation
/// error (≈ `v·2^-52` raw units) stays below the capped epsilon, so the
/// exactness invariant holds on the whole admitted domain.
const MAX_SNAP_RAW: f64 = (1i64 << 51) as f64;

/// Snap a typed display qty to the instrument size step, in RAW-INTEGER
/// space. Invariant: exact on clean `k·step` multiples for ALL admitted
/// magnitudes (`v = qty·10^decs < 2^51`); genuinely off-grid input FLOORS
/// down; inputs at or beyond 2^51 hard-error. The epsilon that rescues a
/// clean multiple's representation error (`0.3·10 = 2.9999999999999996 →
/// +ε → floor 3`) is relative but CAPPED in absolute raw units at 0.499:
/// an uncapped relative epsilon adds ≥ 1 raw unit once `v ≥ ~1e12`,
/// breaking exactness on large clean multiples, while the needed rescue is
/// only `≈ v·2^-52` raw — below the cap everywhere in the admitted domain.
/// The intent must be a floor, not `qty_to_raw`'s round: with
/// `step_raw == 1` (every step of the form `10^-decs`) the grid floor is
/// vacuous, and a round would carry fractional raw ≥ 0.5 UP past typed
/// intent (`0.25` at step 0.1 placing 0.3). Float-space compare-and-clamp
/// misfires the other way: `k·step` parses 1 ulp above `qty`, and a
/// `snapped > qty` clamp undershoots by a FULL step.
pub fn snap_qty_to_step_raw(qty: f64, size_step: f64, decs: u32) -> anyhow::Result<i64> {
    let v = qty * 10f64.powi(decs as i32);
    anyhow::ensure!(
        v < MAX_SNAP_RAW,
        "qty {qty} at {decs} decimals is {v} raw units — at/beyond the \
         2^51 exactness bound; refusing lossy snap"
    );
    let eps = (v * 1e-12).min(0.499);
    let intent_raw = (v + eps).floor() as i64;
    let step_raw = qty_to_raw(size_step, decs).max(1);
    Ok((intent_raw / step_raw) * step_raw)
}

// ── Instruction model ──

#[derive(Clone, Debug, PartialEq)]
pub struct AccountMeta {
    pub pubkey: Pubkey,
    pub is_signer: bool,
    pub is_writable: bool,
}

impl AccountMeta {
    fn ro(pubkey: Pubkey) -> Self {
        Self {
            pubkey,
            is_signer: false,
            is_writable: false,
        }
    }
    fn w(pubkey: Pubkey) -> Self {
        Self {
            pubkey,
            is_signer: false,
            is_writable: true,
        }
    }
    fn ro_signer(pubkey: Pubkey) -> Self {
        Self {
            pubkey,
            is_signer: true,
            is_writable: false,
        }
    }
}

#[derive(Clone, Debug)]
pub struct Instruction {
    pub program_id: Pubkey,
    pub accounts: Vec<AccountMeta>,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct ResolvedLut {
    pub address: Pubkey,
    pub addresses: Vec<Pubkey>,
}

#[derive(Clone, Debug)]
pub struct NewSpotOrderArgs {
    pub instr_id: u32,
    pub side: u8,
    pub ioc: u8,
    pub order_type: u8,
    pub price: f64,
    pub qty: f64,
    pub edge_price: f64,
}

/// One quote of a `SpotQuotesReplace`: `side` 0 = bid, 1 = ask; `price_raw`
/// and `qty_raw` are written verbatim as the new order's price and
/// quantity; `old_id` is the venue order id of the order it replaces.
#[derive(Clone, Debug)]
pub struct QuoteArgs {
    pub side: u8,
    pub price_raw: i64,
    pub qty_raw: i64,
    pub old_id: i64,
}

/// The quotes of one `SpotQuotesReplaceV2` at the most (drv-models
/// `quote_status_v2::MAX_QUOTE_ORDERS`).
pub const MASS_REPLACE_MAX: usize = MAX_QUOTE_ORDERS_V2 as usize;

/// One quote of a `SpotQuotesReplaceV2`: `side` 0 = bid, 1 = ask;
/// `price_raw` and `qty_raw` are the new order's wire price and quantity,
/// sent as their quotients by the instruction's ticks ([`quote_ticks`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PackedQuote {
    pub side: u8,
    pub price_raw: i64,
    pub qty_raw: i64,
}

/// `(price_tick, qty_tick)`: the greatest common divisor of the quotes'
/// `price_raw` and that of their `qty_raw`. `None` when a tick is 0 (no
/// quote, or every value 0), is past `i64::MAX`, or leaves a value's
/// quotient outside `0..=u32::MAX` (a negative value, or a gcd too small).
#[must_use]
pub fn quote_ticks(quotes: &[PackedQuote]) -> Option<(i64, i64)> {
    fn gcd(mut a: u64, mut b: u64) -> u64 {
        while b != 0 {
            (a, b) = (b, a % b);
        }
        a
    }
    let tick = |value: fn(&PackedQuote) -> i64| -> Option<i64> {
        let g = quotes
            .iter()
            .fold(0u64, |g, q| gcd(g, value(q).unsigned_abs()));
        let tick = i64::try_from(g).ok().filter(|t| *t > 0)?;
        quotes
            .iter()
            .all(|q| u32::try_from(value(q) / tick).is_ok())
            .then_some(tick)
    };
    Some((tick(|q| q.price_raw)?, tick(|q| q.qty_raw)?))
}

#[derive(Clone, Debug)]
pub struct SpotOrderCancelArgs {
    pub instr_id: u32,
    pub side: u8,
    pub order_id: i64,
}

#[derive(Clone, Debug)]
pub struct DepositArgs {
    pub token_id: u32,
    pub amount: f64,
    pub deposit_all: bool,
    /// Client primary account already exists? First deposit (false) also
    /// creates client primary/community + the client LUT (kit
    /// `instructions.ts::buildDepositInstruction` exists=false branch).
    pub exists: bool,
    /// Only read when `exists == false` (the builder passes slot-1 already
    /// applied — callers hand `get_slot()? - 1`).
    pub lut_slot: u32,
    pub custom_id: i64,
}

/// The index of `venue_ixs[0]` in a [`TxBuilder::build_signed_tx`]
/// transaction: the ComputeBudget instructions precede it.
pub const FIRST_VENUE_IX: u8 = 2;

pub struct TxBuilder<'a> {
    pub ctx: &'a VenueContext,
    pub compute_unit_limit: u32,
    pub compute_unit_price_microlamports: u64,
    /// One SPL Memo instruction after the venue instructions (spec §1.6
    /// step 1).
    pub memo_tag: bool,
}

impl TxBuilder<'_> {
    fn instr(&self, instr_id: u32) -> anyhow::Result<&crate::tx::accounts::InstrMeta> {
        self.ctx
            .dir
            .instruments
            .get(&instr_id)
            .with_context(|| format!("unknown instr_id {instr_id}"))
    }

    fn spot_ctx_metas(&self, instr_id: u32) -> anyhow::Result<Vec<AccountMeta>> {
        // kit context-builders.ts::getSpotContext (8 writable accounts).
        let m = self.instr(instr_id)?;
        let d = &self.ctx.dir;
        let by_tag = |tag: AccountType| {
            instr_account_by_tag(
                &d.program_id,
                d.version,
                tag as u32,
                m.asset_token_id,
                m.crncy_token_id,
                &d.drvs_authority,
            )
        };
        Ok(vec![
            AccountMeta::w(by_tag(AccountType::Instr)),
            AccountMeta::w(by_tag(AccountType::SpotBidsTree)),
            AccountMeta::w(by_tag(AccountType::SpotAsksTree)),
            AccountMeta::w(by_tag(AccountType::SpotBidOrders)),
            AccountMeta::w(by_tag(AccountType::SpotAskOrders)),
            AccountMeta::w(by_tag(AccountType::SpotLines)),
            AccountMeta::w(m.maps_address),
            AccountMeta::w(spot_client_infos_address(d, m)),
        ])
    }

    fn spot_one_sided_ctx_metas(
        &self,
        instr_id: u32,
        side: u8,
    ) -> anyhow::Result<Vec<AccountMeta>> {
        // kit context-builders.ts::getSpotOneSidedContext (6 writable accounts).
        let m = self.instr(instr_id)?;
        let d = &self.ctx.dir;
        let by_tag = |tag: AccountType| {
            instr_account_by_tag(
                &d.program_id,
                d.version,
                tag as u32,
                m.asset_token_id,
                m.crncy_token_id,
                &d.drvs_authority,
            )
        };
        let (tree, orders) = if side == 0 {
            (AccountType::SpotBidsTree, AccountType::SpotBidOrders)
        } else {
            (AccountType::SpotAsksTree, AccountType::SpotAskOrders)
        };
        Ok(vec![
            AccountMeta::w(by_tag(AccountType::Instr)),
            AccountMeta::w(by_tag(tree)),
            AccountMeta::w(by_tag(orders)),
            AccountMeta::w(by_tag(AccountType::SpotLines)),
            AccountMeta::w(m.maps_address),
            AccountMeta::w(spot_client_infos_address(d, m)),
        ])
    }

    /// kit spot-instructions.ts::buildNewSpotOrderInstruction (no referral).
    pub fn new_spot_order_ix(&self, a: &NewSpotOrderArgs) -> anyhow::Result<Instruction> {
        let m = self.instr(a.instr_id)?;
        let qty_raw = qty_to_raw(a.qty, m.asset_decs);
        self.new_spot_order_ix_raw(a, price_to_raw(a.price), qty_raw)
    }

    /// Wire-exact entry point: `price_raw` and `qty_raw` are written
    /// verbatim as the order's price and amount; `a.price` and `a.qty` are
    /// not read. A display float holds neither exactly past 2^53 raw units:
    /// the round trip (÷10^decs then ×10^decs + round) rounds a quantity UP
    /// 1–2 raw units for amounts ≥ ~2^51, which oversells a balance-derived
    /// close (the venue rejects, never clamps).
    pub fn new_spot_order_ix_raw(
        &self,
        a: &NewSpotOrderArgs,
        price_raw: i64,
        qty_raw: i64,
    ) -> anyhow::Result<Instruction> {
        let data = NewSpotOrderData {
            tag: 12,
            ioc: a.ioc,
            order_type: a.order_type,
            side: a.side,
            instr_id: InstrId(a.instr_id),
            price: price_raw,
            amount: CappedI64 { value: qty_raw },
            edge_price: price_to_raw(a.edge_price),
        };
        Ok(Instruction {
            program_id: self.ctx.dir.program_id,
            accounts: self.spot_order_metas(a.instr_id)?,
            data: bytemuck::bytes_of(&data).to_vec(),
        })
    }

    /// The 14 accounts of `NewSpotOrder` (12) and of `SpotQuotesReplace`
    /// (34): kit `buildSpotQuotesReplaceInstruction` builds 34's list as
    /// 12's (no referral).
    fn spot_order_metas(&self, instr_id: u32) -> anyhow::Result<Vec<AccountMeta>> {
        let m = self.instr(instr_id)?;
        let d = &self.ctx.dir;
        let mut accounts = vec![
            AccountMeta::ro_signer(self.ctx.signer),
            AccountMeta::ro(d.root_account),
            AccountMeta::w(self.ctx.client_primary),
            AccountMeta::w(self.ctx.client_community),
        ];
        accounts.extend(self.spot_ctx_metas(instr_id)?);
        // Community: writable only for the DRVS instrument (asset id 0).
        let community = if m.asset_token_id == 0 {
            AccountMeta::w(d.community_account)
        } else {
            AccountMeta::ro(d.community_account)
        };
        accounts.push(community);
        accounts.push(AccountMeta::ro(Pubkey::from_str(SYSTEM_PROGRAM)?));
        Ok(accounts)
    }

    /// kit spot-instructions.ts::buildSpotQuotesReplaceInstruction (no
    /// referral): `SpotQuotesReplaceData` with `bump` 0 and
    /// `bail_on_order_not_found` 1, then one `QuoteOrder` per quote, in
    /// order. The mask holds the count in bits 0–3 and quote `i`'s side in
    /// bit `4 + i` (1 = ask).
    pub fn spot_quotes_replace_ix(
        &self,
        instr_id: u32,
        order_type: u8,
        quotes: &[QuoteArgs],
    ) -> anyhow::Result<Instruction> {
        anyhow::ensure!(
            (1..=MAX_QUOTE_ORDERS).contains(&quotes.len()),
            "a quote replace of {} quotes: it takes 1 to {MAX_QUOTE_ORDERS}",
            quotes.len()
        );
        let mut mask = quotes.len() as u16;
        for (i, q) in quotes.iter().enumerate() {
            // A side past 1 would set the next quote's bit.
            anyhow::ensure!(q.side <= 1, "quote {i}: side {} is not 0 or 1", q.side);
            mask |= u16::from(q.side) << (4 + i);
        }
        let head = SpotQuotesReplaceData {
            tag: 34,
            bump: 0,
            order_type,
            bail_on_order_not_found: 1,
            mask: QuoteMask(mask),
            padding_u16: 0,
            instr_id: InstrId(instr_id),
            padding_u32: 0,
        };
        let mut data = bytemuck::bytes_of(&head).to_vec();
        for q in quotes {
            data.extend_from_slice(bytemuck::bytes_of(&QuoteOrder {
                new_price: q.price_raw,
                new_qty: CappedI64 { value: q.qty_raw },
                old_id: q.old_id,
            }));
        }
        Ok(Instruction {
            program_id: self.ctx.dir.program_id,
            accounts: self.spot_order_metas(instr_id)?,
            data,
        })
    }

    /// `SpotQuotesReplaceV2` (88) with `MassCancel`: every order of the
    /// client on `instr_id` goes, then each quote is placed. Head with
    /// `bump` 0, `order_type` 3, `quotes_sides` bit `i` = quote `i`'s side,
    /// the ticks of [`quote_ticks`]; then one `QuoteOrderPacked` per quote,
    /// in the given order. `NewSpotOrder`'s accounts.
    pub fn spot_mass_replace_ix(
        &self,
        instr_id: u32,
        quotes: &[PackedQuote],
    ) -> anyhow::Result<Instruction> {
        self.quotes_replace_v2_ix(instr_id, quotes, None)
    }

    /// `SpotQuotesReplaceV2` (88) with no flag: the order each quote names
    /// goes, then each quote is placed; every other order stays. `old_ids`:
    /// one venue order id per quote, in the given order, 0 for none, sent
    /// after the `QuoteOrderPacked`s. The venue skips a named order that
    /// rests no more, and refuses a quote that names an order of the other
    /// side. Else as [`Self::spot_mass_replace_ix`].
    pub fn spot_partial_replace_ix(
        &self,
        instr_id: u32,
        quotes: &[PackedQuote],
        old_ids: &[i64],
    ) -> anyhow::Result<Instruction> {
        anyhow::ensure!(
            old_ids.len() == quotes.len(),
            "{} old ids for {} quotes",
            old_ids.len(),
            quotes.len()
        );
        self.quotes_replace_v2_ix(instr_id, quotes, Some(old_ids))
    }

    /// `SpotQuotesReplaceV2` (88): with `MassCancel` when `old_ids` is
    /// `None`; else with no flag, and `old_ids` after the quotes.
    fn quotes_replace_v2_ix(
        &self,
        instr_id: u32,
        quotes: &[PackedQuote],
        old_ids: Option<&[i64]>,
    ) -> anyhow::Result<Instruction> {
        anyhow::ensure!(
            (1..=MASS_REPLACE_MAX).contains(&quotes.len()),
            "a mass replace of {} quotes: it takes 1 to {MASS_REPLACE_MAX}",
            quotes.len()
        );
        let mut sides = QuoteSides::default();
        for (i, q) in quotes.iter().enumerate() {
            // A side past 1 would set the next quote's bit.
            anyhow::ensure!(q.side <= 1, "quote {i}: side {} is not 0 or 1", q.side);
            sides.0 |= u32::from(q.side) << i;
        }
        let (price_tick, qty_tick) = quote_ticks(quotes)
            .context("no tick carries each quote's price and quantity in a u32")?;
        let mut config = QuotesConfig::default();
        if old_ids.is_none() {
            config.set_flag(QuotesFlag::MassCancel);
        }
        let head = SpotQuotesReplaceDataV2 {
            tag: 88,
            bump: 0,
            order_type: 3,
            config,
            quotes_sides: sides,
            instr_id: InstrId(instr_id),
            quotes_amount: u8::try_from(quotes.len())?,
            padding_u8: 0,
            padding_u16: 0,
            price_tick,
            qty_tick,
        };
        let mut data = bytemuck::bytes_of(&head).to_vec();
        for q in quotes {
            data.extend_from_slice(bytemuck::bytes_of(&QuoteOrderPacked {
                price: u32::try_from(q.price_raw / price_tick)?,
                qty: u32::try_from(q.qty_raw / qty_tick)?,
            }));
        }
        for id in old_ids.unwrap_or_default() {
            data.extend_from_slice(&id.to_le_bytes());
        }
        Ok(Instruction {
            program_id: self.ctx.dir.program_id,
            accounts: self.spot_order_metas(instr_id)?,
            data,
        })
    }

    /// kit spot-instructions.ts::buildSpotOrderCancelInstruction.
    pub fn spot_order_cancel_ix(&self, a: &SpotOrderCancelArgs) -> anyhow::Result<Instruction> {
        let m = self.instr(a.instr_id)?;
        let d = &self.ctx.dir;
        let data = SpotOrderCancelData {
            tag: 13,
            side: a.side,
            padding_u16: 0,
            instr_id: InstrId(a.instr_id),
            order_id: a.order_id,
        };
        let mut accounts = vec![
            AccountMeta::ro_signer(self.ctx.signer),
            AccountMeta::ro(d.root_account),
            AccountMeta::w(self.ctx.client_primary),
        ];
        accounts.extend(self.spot_one_sided_ctx_metas(a.instr_id, a.side)?);
        accounts.push(AccountMeta::ro(Pubkey::from_str(SYSTEM_PROGRAM)?));
        if m.asset_token_id == 0 {
            accounts.push(AccountMeta::w(d.community_account));
            accounts.push(AccountMeta::w(self.ctx.client_community));
        }
        Ok(Instruction {
            program_id: d.program_id,
            accounts,
            data: bytemuck::bytes_of(&data).to_vec(),
        })
    }

    /// kit spot-instructions.ts::buildSpotMassCancelInstruction: every order
    /// of the client on the instrument, both sides.
    pub fn spot_mass_cancel_ix(&self, instr_id: u32) -> anyhow::Result<Instruction> {
        let m = self.instr(instr_id)?;
        let d = &self.ctx.dir;
        let mut data: SpotMassCancelData = bytemuck::Zeroable::zeroed();
        data.tag = 15;
        data.instr_id = InstrId(instr_id);
        let drvs = m.asset_token_id == 0;
        let mut accounts = vec![
            AccountMeta::ro_signer(self.ctx.signer),
            AccountMeta::ro(d.root_account),
            AccountMeta::w(self.ctx.client_primary),
        ];
        accounts.extend(self.spot_ctx_metas(instr_id)?);
        // Community: writable only for the DRVS instrument (asset id 0).
        accounts.push(if drvs {
            AccountMeta::w(d.community_account)
        } else {
            AccountMeta::ro(d.community_account)
        });
        accounts.push(AccountMeta::ro(Pubkey::from_str(SYSTEM_PROGRAM)?));
        if drvs {
            accounts.push(AccountMeta::w(self.ctx.client_community));
        }
        Ok(Instruction {
            program_id: d.program_id,
            accounts,
            data: bytemuck::bytes_of(&data).to_vec(),
        })
    }

    /// kit instructions.ts::buildDepositInstruction (privateMode off,
    /// referral off, token_id != 0 — the USDC path).
    pub fn deposit_ix(&self, a: &DepositArgs) -> anyhow::Result<Instruction> {
        let d = &self.ctx.dir;
        let token = d
            .tokens
            .get(&a.token_id)
            .with_context(|| format!("token {} not in registry", a.token_id))?;
        anyhow::ensure!(
            a.token_id != 0,
            "DRVS (token 0) deposit path is not supported"
        );
        let token_program = Pubkey::from_str(if token.token2022 {
            TOKEN_2022_PROGRAM
        } else {
            TOKEN_PROGRAM
        })?;
        let client_ata = associated_token_address(&self.ctx.signer, &token_program, &token.mint);
        let mut accounts = vec![
            AccountMeta::ro_signer(self.ctx.signer),
            AccountMeta::w(client_ata),
            AccountMeta::w(token.vault),
            AccountMeta::ro(token.mint),
            if a.exists {
                AccountMeta::ro(d.root_account)
            } else {
                AccountMeta::w(d.root_account)
            },
            AccountMeta::ro(program_token_account(
                &d.program_id,
                d.version,
                &token.mint,
                &d.drvs_authority,
            )),
            AccountMeta::w(self.ctx.client_primary),
            AccountMeta::ro(Pubkey::from_str(SYSTEM_PROGRAM)?),
            AccountMeta::ro(token_program),
        ];
        let (lut_slot, ref_id) = if a.exists {
            (0u32, 0u32)
        } else {
            accounts.push(AccountMeta::w(self.ctx.client_community));
            accounts.push(AccountMeta::w(lookup_table_address(
                &self.ctx.signer,
                u64::from(a.lut_slot),
            )));
            accounts.push(AccountMeta::w(Pubkey::from_str(
                ADDRESS_LOOKUP_TABLE_PROGRAM,
            )?));
            (a.lut_slot, 0u32)
        };
        let data = DepositData {
            tag: 7,
            competition_id: 0,
            deposit_all: u8::from(a.deposit_all),
            padding_u8: 0,
            token_id: a.token_id,
            amount: CappedI64 {
                value: qty_to_raw(a.amount, token.decimals),
            },
            lut_slot,
            ref_id,
            custom_id: a.custom_id,
        };
        Ok(Instruction {
            program_id: d.program_id,
            accounts,
            data: bytemuck::bytes_of(&data).to_vec(),
        })
    }

    /// Perp DATA-BYTES encoders: the data only, no account metas and no client.
    /// Arg list mirrors the wire struct field-for-field (spec §2.2) — an
    /// args struct lands with a perp client, not before.
    #[allow(clippy::too_many_arguments)]
    pub fn new_perp_order_data(
        &self,
        instr_id: u32,
        side: u8,
        ioc: u8,
        leverage: u8,
        order_type: u8,
        price: f64,
        qty: f64,
        edge_price: f64,
    ) -> anyhow::Result<Vec<u8>> {
        let m = self.instr(instr_id)?;
        let data = NewPerpOrderData {
            tag: 19,
            ioc,
            leverage,
            order_type,
            side,
            padding_u8: 0,
            padding_u16: 0,
            padding_u32: 0,
            instr_id: InstrId(instr_id),
            price: price_to_raw(price),
            amount: CappedI64 {
                value: qty_to_raw(qty, m.asset_decs),
            },
            edge_price: price_to_raw(edge_price),
        };
        Ok(bytemuck::bytes_of(&data).to_vec())
    }

    #[must_use]
    pub fn perp_order_cancel_data(&self, instr_id: u32, side: u8, order_id: i64) -> Vec<u8> {
        let data = PerpOrderCancelData {
            tag: 30,
            side,
            padding_u16: 0,
            instr_id: InstrId(instr_id),
            order_id,
        };
        bytemuck::bytes_of(&data).to_vec()
    }

    #[must_use]
    pub fn perp_mass_cancel_data(&self, instr_id: u32) -> Vec<u8> {
        let data = PerpMassCancelData {
            tag: 36,
            padding_u8: 0,
            padding_u16: 0,
            instr_id: InstrId(instr_id),
        };
        bytemuck::bytes_of(&data).to_vec()
    }

    fn compute_budget_ixs(&self) -> anyhow::Result<[Instruction; FIRST_VENUE_IX as usize]> {
        let program_id = Pubkey::from_str(COMPUTE_BUDGET_PROGRAM)?;
        let mut limit = vec![2u8]; // SetComputeUnitLimit
        limit.extend_from_slice(&self.compute_unit_limit.to_le_bytes());
        let mut price = vec![3u8]; // SetComputeUnitPrice
        price.extend_from_slice(&self.compute_unit_price_microlamports.to_le_bytes());
        Ok([
            Instruction {
                program_id,
                accounts: vec![],
                data: limit,
            },
            Instruction {
                program_id,
                accounts: vec![],
                data: price,
            },
        ])
    }

    /// The memo instruction of `memo_tag`: no account, data = [`MEMO_TEXT`].
    fn memo_ix() -> anyhow::Result<Instruction> {
        Ok(Instruction {
            program_id: Pubkey::from_str(MEMO_PROGRAM_ID)?,
            accounts: vec![],
            data: MEMO_TEXT.as_bytes().to_vec(),
        })
    }

    /// §1.6 steps 1–5: prepend ComputeBudget, append the memo when
    /// `memo_tag` is set, compile v0 (+LUT compression), ed25519-sign. Pure
    /// up to signing — the §2.3 testable seam.
    pub fn build_signed_tx(
        &self,
        venue_ixs: &[Instruction],
        signing_key: &SigningKey,
        blockhash: &str,
        luts: &[ResolvedLut],
    ) -> anyhow::Result<VersionedTransaction> {
        let fee_payer = Pubkey::new_from_array(signing_key.verifying_key().to_bytes());
        anyhow::ensure!(
            fee_payer == self.ctx.signer,
            "signing key pubkey != context signer (fee payer = hot wallet, §1.6)"
        );
        let message = self.message(venue_ixs, fee_payer, blockhash, luts)?;
        let signature = signing_key.sign(&message).to_bytes();
        Ok(VersionedTransaction {
            signatures: vec![signature],
            message,
        })
    }

    /// The transaction [`Self::build_signed_tx`] builds for the fee payer
    /// `ctx.signer`, its signature 64 zero bytes; no key is read.
    pub fn build_unsigned_tx(
        &self,
        venue_ixs: &[Instruction],
        blockhash: &str,
        luts: &[ResolvedLut],
    ) -> anyhow::Result<VersionedTransaction> {
        let message = self.message(venue_ixs, self.ctx.signer, blockhash, luts)?;
        Ok(VersionedTransaction {
            signatures: vec![[0u8; 64]],
            message,
        })
    }

    /// §1.6 steps 1–4: ComputeBudget, the venue instructions, the memo when
    /// `memo_tag` is set; the v0 message for `fee_payer`.
    fn message(
        &self,
        venue_ixs: &[Instruction],
        fee_payer: Pubkey,
        blockhash: &str,
        luts: &[ResolvedLut],
    ) -> anyhow::Result<Vec<u8>> {
        let [cu_limit, cu_price] = self.compute_budget_ixs()?;
        let mut ixs = vec![cu_limit, cu_price];
        ixs.extend(venue_ixs.iter().cloned());
        if self.memo_tag {
            ixs.push(Self::memo_ix()?);
        }
        let blockhash32: [u8; 32] = bs58::decode(blockhash)
            .into_vec()
            .context("blockhash base58")?
            .try_into()
            .map_err(|_| anyhow::anyhow!("blockhash not 32 bytes"))?;
        compile_v0_message(fee_payer, &ixs, blockhash32, luts)
    }
}

#[derive(Clone, Debug)]
pub struct VersionedTransaction {
    pub signatures: Vec<[u8; 64]>,
    pub message: Vec<u8>,
}

impl VersionedTransaction {
    #[must_use]
    pub fn serialize(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + self.signatures.len() * 64 + self.message.len());
        shortvec(self.signatures.len(), &mut out);
        for sig in &self.signatures {
            out.extend_from_slice(sig);
        }
        out.extend_from_slice(&self.message);
        out
    }

    #[must_use]
    pub fn base64(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(self.serialize())
    }

    /// The transaction id = first signature, base58.
    #[must_use]
    pub fn signature_base58(&self) -> String {
        bs58::encode(self.signatures[0]).into_string()
    }
}

/// Solana compact-u16 length prefix.
fn shortvec(n: usize, out: &mut Vec<u8>) {
    let mut v = n as u32;
    loop {
        let mut byte = (v & 0x7f) as u8;
        v >>= 7;
        if v != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if v == 0 {
            break;
        }
    }
}

/// @solana/kit's address comparator (`addresses::getAddressComparator` =
/// `Intl.Collator("en", { caseFirst: "lower", sensitivity: "variant" })`)
/// ported for base58 strings: digits sort before letters (numeric order),
/// letters compare case-insensitively at the primary level, and case breaks
/// ties with LOWERCASE first. Shorter prefix sorts first.
fn kit_address_cmp(a: &str, b: &str) -> std::cmp::Ordering {
    fn primary(c: u8) -> u8 {
        match c {
            b'0'..=b'9' => c - b'0',
            _ => 10 + (c.to_ascii_lowercase() - b'a'),
        }
    }
    a.bytes()
        .map(primary)
        .cmp(b.bytes().map(primary))
        .then_with(|| {
            a.bytes()
                .map(|c| u8::from(c.is_ascii_uppercase()))
                .cmp(b.bytes().map(|c| u8::from(c.is_ascii_uppercase())))
        })
}

fn cmp_keys(a: &Pubkey, b: &Pubkey) -> std::cmp::Ordering {
    kit_address_cmp(&a.to_string(), &b.to_string())
}

/// v0 message compiler, ported to match @solana/kit's compiled output
/// (byte-gated by tests/golden_signed_tx.rs; ordering semantics from
/// `@solana/transaction-messages` `getOrderedAccountsFromAddressMap`):
/// - fee payer first, then static keys before LUT-resolved keys;
/// - within statics: writable signers, readonly signers, writable
///   non-signers, readonly non-signers — each class sorted by the kit
///   address comparator (base58 collation, NOT first-appearance);
/// - invoked program ids are readonly non-signers and NEVER moved to a LUT;
/// - LUT compression moves matching non-signer keys into per-table
///   writable/readonly index lists; tables sorted by the comparator, index
///   lists sorted by the member ADDRESS (not table position);
/// - runtime index space: [static keys] ++ [all LUT writables, table order]
///   ++ [all LUT readonlys, table order].
fn compile_v0_message(
    fee_payer: Pubkey,
    ixs: &[Instruction],
    blockhash: [u8; 32],
    luts: &[ResolvedLut],
) -> anyhow::Result<Vec<u8>> {
    #[derive(Default, Clone, Copy)]
    struct Role {
        signer: bool,
        writable: bool,
        invoked: bool,
    }
    let mut roles: std::collections::HashMap<Pubkey, Role> = std::collections::HashMap::new();
    let mut upsert = |key: Pubkey, signer: bool, writable: bool, invoked: bool| {
        let entry = roles.entry(key).or_default();
        entry.signer |= signer;
        entry.writable |= writable;
        entry.invoked |= invoked;
    };
    upsert(fee_payer, true, true, false);
    for ix in ixs {
        upsert(ix.program_id, false, false, true);
        for meta in &ix.accounts {
            upsert(meta.pubkey, meta.is_signer, meta.is_writable, false);
        }
    }

    let class_of = |r: &Role| -> u8 {
        match (r.signer, r.writable) {
            (true, true) => 0,
            (true, false) => 1,
            (false, true) => 2,
            (false, false) => 3,
        }
    };
    let mut classes: [Vec<Pubkey>; 4] = Default::default();
    for (key, role) in &roles {
        if *key == fee_payer {
            continue;
        }
        classes[class_of(role) as usize].push(*key);
    }
    for class in &mut classes {
        class.sort_by(cmp_keys);
    }

    // Tables in comparator order (kit sorts lookups by table address).
    let mut lut_order: Vec<usize> = (0..luts.len()).collect();
    lut_order.sort_by(|x, y| cmp_keys(&luts[*x].address, &luts[*y].address));
    // LUT extraction from the two non-signer classes.
    let mut lookups: Vec<(Pubkey, Vec<Pubkey>, Vec<Pubkey>)> = lut_order
        .iter()
        .map(|&i| (luts[i].address, Vec::new(), Vec::new()))
        .collect();
    let in_lut = |key: &Pubkey| -> Option<usize> {
        // Comparator-first table wins when a key is in several (kit
        // shouldReplaceEntry rule); lut_order is already comparator-sorted.
        lut_order
            .iter()
            .position(|&i| luts[i].addresses.contains(key))
    };
    let mut static_keys = vec![fee_payer];
    static_keys.extend(classes[0].iter().copied());
    static_keys.extend(classes[1].iter().copied());
    let mut static_wn = Vec::new();
    for key in &classes[2] {
        match in_lut(key) {
            Some(t) if !roles[key].invoked => lookups[t].1.push(*key),
            _ => static_wn.push(*key),
        }
    }
    let mut static_rn = Vec::new();
    for key in &classes[3] {
        match in_lut(key) {
            Some(t) if !roles[key].invoked => lookups[t].2.push(*key),
            _ => static_rn.push(*key),
        }
    }
    static_keys.extend(static_wn.iter().copied());
    static_keys.extend(static_rn.iter().copied());

    let num_signers = 1 + classes[0].len() + classes[1].len();
    let num_readonly_signed = classes[1].len();
    let num_readonly_unsigned = static_rn.len();

    // Runtime index map.
    let mut index_of: std::collections::HashMap<Pubkey, u8> = std::collections::HashMap::new();
    for (i, key) in static_keys.iter().enumerate() {
        index_of.insert(*key, u8::try_from(i).context("too many static keys")?);
    }
    let mut next = static_keys.len();
    for (_, writables, _) in &lookups {
        for key in writables {
            index_of.insert(*key, u8::try_from(next).context("too many keys")?);
            next += 1;
        }
    }
    for (_, _, readonlys) in &lookups {
        for key in readonlys {
            index_of.insert(*key, u8::try_from(next).context("too many keys")?);
            next += 1;
        }
    }

    // Serialize.
    let mut out = vec![0x80u8]; // v0 prefix
    out.push(u8::try_from(num_signers).context("signers")?);
    out.push(u8::try_from(num_readonly_signed).context("ro signed")?);
    out.push(u8::try_from(num_readonly_unsigned).context("ro unsigned")?);
    shortvec(static_keys.len(), &mut out);
    for key in &static_keys {
        out.extend_from_slice(key.as_ref());
    }
    out.extend_from_slice(&blockhash);
    shortvec(ixs.len(), &mut out);
    for ix in ixs {
        out.push(index_of[&ix.program_id]);
        shortvec(ix.accounts.len(), &mut out);
        for meta in &ix.accounts {
            out.push(index_of[&meta.pubkey]);
        }
        shortvec(ix.data.len(), &mut out);
        out.extend_from_slice(&ix.data);
    }
    let used_lookups: Vec<_> = lookups
        .iter()
        .filter(|(_, w, r)| !w.is_empty() || !r.is_empty())
        .collect();
    shortvec(used_lookups.len(), &mut out);
    for (table, writables, readonlys) in used_lookups {
        out.extend_from_slice(table.as_ref());
        shortvec(writables.len(), &mut out);
        for key in writables {
            let pos = luts
                .iter()
                .find(|l| l.address == *table)
                .and_then(|l| l.addresses.iter().position(|a| a == key))
                .context("lut position")?;
            out.push(u8::try_from(pos).context("lut index")?);
        }
        shortvec(readonlys.len(), &mut out);
        for key in readonlys {
            let pos = luts
                .iter()
                .find(|l| l.address == *table)
                .and_then(|l| l.addresses.iter().position(|a| a == key))
                .context("lut position")?;
            out.push(u8::try_from(pos).context("lut index")?);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shortvec_matches_solana_compact_u16() {
        let mut out = Vec::new();
        shortvec(0, &mut out);
        assert_eq!(out, [0x00]);
        out.clear();
        shortvec(127, &mut out);
        assert_eq!(out, [0x7f]);
        out.clear();
        shortvec(128, &mut out);
        assert_eq!(out, [0x80, 0x01]);
        out.clear();
        shortvec(300, &mut out);
        assert_eq!(out, [0xac, 0x02]);
    }

    #[test]
    fn scaling_rounds_like_kit() {
        assert_eq!(price_to_raw(152.25), 152_250_000_000);
        assert_eq!(qty_to_raw(0.033, 9), 33_000_000);
        assert_eq!(qty_to_raw(10.0, 6), 10_000_000);
    }

    /// A clean `k·step` input must snap to EXACTLY k steps.
    /// A float-space `snapped > qty` clamp misfires here (`3 × 0.1 =
    /// 0.30000000000000004 > 0.3` ⇒ a full-step silent undershoot); the
    /// raw-integer snap collapses the ulp via `qty_to_raw`'s rounding.
    #[test]
    fn snap_preserves_clean_step_multiples() {
        // Misfires reproduced at step 0.1, decs 1.
        assert_eq!(snap_qty_to_step_raw(0.3, 0.1, 1).unwrap(), 3);
        assert_eq!(snap_qty_to_step_raw(0.6, 0.1, 1).unwrap(), 6);
        assert_eq!(snap_qty_to_step_raw(0.7, 0.1, 1).unwrap(), 7);
        assert_eq!(snap_qty_to_step_raw(1.2, 0.1, 1).unwrap(), 12);
        assert_eq!(snap_qty_to_step_raw(1.4, 0.1, 1).unwrap(), 14);
        assert_eq!(snap_qty_to_step_raw(1.7, 0.1, 1).unwrap(), 17);
        assert_eq!(snap_qty_to_step_raw(2.4, 0.1, 1).unwrap(), 24);
        // Exhaustive sweep: every clean k·step across decs 1..=9 is exact.
        for decs in 1..=9u32 {
            let step = 10f64.powi(-(decs as i32));
            for k in 1..=1000i64 {
                let typed = k as f64 * step; // what the operator's parse yields
                assert_eq!(
                    snap_qty_to_step_raw(typed, step, decs).unwrap(),
                    k,
                    "clean {k}·step misfired at decs {decs}"
                );
            }
        }
    }

    /// Typo tolerance floors DOWN, never up past intent — including where
    /// `step_raw == 1` makes the grid floor vacuous and only the
    /// epsilon-floored intent stands between a fractional raw ≥ 0.5 and a
    /// round-to-nearest overshoot (`0.25` at step 0.1
    /// snapped to raw 3 = placing 0.3, +20% over typed intent).
    #[test]
    fn snap_floors_off_grid_input_down() {
        // step_raw == 1 (the bin's only calling convention): round would
        // say 3 for both — the floor says 2.
        assert_eq!(snap_qty_to_step_raw(0.25, 0.1, 1).unwrap(), 2);
        assert_eq!(snap_qty_to_step_raw(0.29, 0.1, 1).unwrap(), 2);
        // Clean multiple at the same shape stays exact.
        assert_eq!(snap_qty_to_step_raw(0.3, 0.1, 1).unwrap(), 3);
        // decs-9, step_raw == 1: fractional raw .6 floors, never rounds up.
        assert_eq!(
            snap_qty_to_step_raw(0.033_999_999_6, 1e-9, 9).unwrap(),
            33_999_999
        );
        // Representation-error input snaps to its intended grid point.
        assert_eq!(snap_qty_to_step_raw(0.033, 1e-3, 9).unwrap(), 33_000_000);
        // Genuinely off-grid (just under the next multiple): floors down.
        assert_eq!(
            snap_qty_to_step_raw(0.033_999_9, 1e-3, 9).unwrap(),
            33_000_000
        );
        // Zero / negative collapse to ≤ 0 (caller's qty > 0 gate rejects).
        assert_eq!(snap_qty_to_step_raw(0.0, 1e-3, 9).unwrap(), 0);
        assert!(snap_qty_to_step_raw(-0.5, 1e-3, 9).unwrap() <= 0);
    }

    /// The epsilon is capped in ABSOLUTE raw units — an
    /// uncapped relative epsilon adds ≥ 1 raw unit once v ≥ ~1e12, breaking
    /// exactness on large clean multiples (snap(1000.0) read
    /// 1_000_000_000_001). Exactness holds across the admitted domain
    /// (v < 2^51); at/beyond the bound the snap hard-errors.
    #[test]
    fn snap_is_exact_at_large_magnitudes_and_bounds_its_domain() {
        // Previously +1 raw with the uncapped relative epsilon.
        assert_eq!(
            snap_qty_to_step_raw(1000.0, 1e-9, 9).unwrap(),
            1_000_000_000_000
        );
        assert_eq!(
            snap_qty_to_step_raw(5000.0, 1e-9, 9).unwrap(),
            5_000_000_000_000
        );
        // Large admitted clean multiple stays exact.
        assert_eq!(
            snap_qty_to_step_raw(2_000_000.0, 1e-9, 9).unwrap(),
            2_000_000_000_000_000
        );
        // Worst-ulp clean multiple just under the bound (replica-scanned:
        // zero deficit across [2^51 - 2e5, 2^51)).
        let k = (1i64 << 51) - 1;
        assert_eq!(snap_qty_to_step_raw(k as f64 * 1e-9, 1e-9, 9).unwrap(), k);
        // At and beyond 2^51: hard error, never a lossy snap.
        assert!(snap_qty_to_step_raw((1i64 << 51) as f64 * 1e-9, 1e-9, 9).is_err());
        assert!(snap_qty_to_step_raw(3_000_000.0, 1e-9, 9).is_err());
    }
}
