//! Spot client-info decode (spec §1.8, §2.2): a `SpotClientInfos` account
//! (`AccountType` 12, one per spot instrument) is a 24-byte
//! `SpotTradeAccountHeader` (drv-models `spots/spot_account_header.rs`)
//! followed by 64-byte `SpotClientInfo` rows (`spots/spot_infos.rs:29–41`),
//! row `temp_id` at offset `24 + 64·temp_id`. Tag, version, `instr_id` and
//! the row bound are verified before any field read (Invariant 7).
//!
//! A client's resting orders (spec §1.8, the order-state read): the
//! instrument's `SpotBidOrders` (16) and `SpotAskOrders` (17) accounts hold
//! 64-byte `Order` entries after the same 24-byte header, entry `e` at
//! `24 + 64·e`; `SpotLines` (18) holds 40-byte `PxOrders` lines, line `l` at
//! `24 + 40·l` (drv-models `state/types.rs`). The client's list of a side
//! starts at the row's entry head and follows `cl_next`.

use std::mem::{offset_of, size_of};

use anyhow::{bail, ensure};
use drv_models::constants::nulls::NULL_ORDER;
use drv_models::state::spots::spot_account_header::SPOT_TRADE_ACCOUNT_HEADER_SIZE;
use drv_models::state::spots::spot_infos::SpotClientInfo;
// At the pinned tag v0.2.84 the enum lives under the
// `account_type` submodule, not directly in `types` (types.rs:77/:118).
use drv_models::state::types::account_type::AccountType;
use drv_models::state::types::{Order, PxOrders};

use super::instr::read_u32;

/// drv-models `SPOT_TRADE_ACCOUNT_HEADER_SIZE`, kit
/// `SpotTradeAccountHeaderModel.LENGTH`.
pub const SPOT_TRADE_HEADER_LEN: usize = 24;
/// kit `SpotClientInfoModel.LENGTH`.
const SPOT_CLIENT_INFO_LEN: usize = 64;
/// kit `SpotTradeAccountHeaderModel.OFFSET_INSTR_ID`.
const INSTR_ID_OFFSET: usize = 8;

// Offset-exactness gate vs the pinned drv-models tag AND the kit model
// (`SpotClientInfoModel.OFFSET_*`): a reshape fails the BUILD, not a live
// decode.
const _: () = assert!(SPOT_TRADE_ACCOUNT_HEADER_SIZE == SPOT_TRADE_HEADER_LEN);
const _: () = assert!(size_of::<SpotClientInfo>() == SPOT_CLIENT_INFO_LEN);
const _: () = assert!(offset_of!(SpotClientInfo, avail_asset_tokens) == 16);
const _: () = assert!(offset_of!(SpotClientInfo, avail_crncy_tokens) == 24);
const _: () = assert!(offset_of!(SpotClientInfo, in_orders_asset_tokens) == 32);
const _: () = assert!(offset_of!(SpotClientInfo, in_orders_crncy_tokens) == 40);
const _: () = assert!(offset_of!(SpotClientInfo, bid_slot) == 48);
/// drv-models `Order` (`state/types.rs:338`).
const ORDER_LEN: usize = 64;
/// drv-models `PxOrders` (`state/types.rs:377`).
const PX_ORDERS_LEN: usize = 40;
const _: () = assert!(size_of::<Order>() == ORDER_LEN);
const _: () = assert!(offset_of!(Order, order_id) == 16);
const _: () = assert!(offset_of!(Order, orig_client_id) == 24);
const _: () = assert!(offset_of!(Order, line) == 32);
const _: () = assert!(offset_of!(Order, cl_next) == 56);
const _: () = assert!(size_of::<PxOrders>() == PX_ORDERS_LEN);
const _: () = assert!(offset_of!(PxOrders, price) == 0);

/// The length of the `SpotClientInfos` prefix that ends with row `temp_id`.
#[must_use]
pub fn spot_client_info_end(temp_id: u32) -> u64 {
    SPOT_TRADE_HEADER_LEN as u64 + SPOT_CLIENT_INFO_LEN as u64 * (u64::from(temp_id) + 1)
}

/// Row `temp_id` of instrument `instr_id`'s `SpotClientInfos` account.
/// `bytes` is the account from offset 0: the whole account or its
/// [`spot_client_info_end`] prefix.
pub fn spot_client_info(
    bytes: &[u8],
    expected_version: u32,
    instr_id: u32,
    temp_id: u32,
) -> anyhow::Result<SpotClientInfo> {
    ensure!(
        bytes.len() >= SPOT_TRADE_HEADER_LEN,
        "spot client infos account too short: {} < {SPOT_TRADE_HEADER_LEN}",
        bytes.len()
    );
    let tag = read_u32(bytes, 0)?;
    let version = read_u32(bytes, 4)?;
    let got_instr = read_u32(bytes, INSTR_ID_OFFSET)?;
    if tag != AccountType::SpotClientInfos as u32 {
        bail!(
            "spot client infos tag mismatch: got {tag}, want {}",
            AccountType::SpotClientInfos as u32
        );
    }
    if version != expected_version {
        bail!("spot client infos version mismatch: got {version}, want {expected_version}");
    }
    if got_instr != instr_id {
        bail!("spot client infos instr_id mismatch: got {got_instr}, want {instr_id}");
    }
    let end = spot_client_info_end(temp_id);
    let start = end - SPOT_CLIENT_INFO_LEN as u64;
    ensure!(
        end <= bytes.len() as u64,
        "spot client info row {temp_id} out of range: needs {end} bytes, got {}",
        bytes.len()
    );
    bytemuck::try_pod_read_unaligned::<SpotClientInfo>(&bytes[start as usize..end as usize])
        .map_err(|e| anyhow::anyhow!("spot client info row {temp_id} read: {e}"))
}

/// Order count of a `bids_entry` / `asks_entry`: its high u16 (kit
/// `client-queries.ts:182–185`).
#[must_use]
pub fn order_count(entry: u32) -> u32 {
    entry >> 16
}

/// One resting order of a client, as the order accounts hold it (spec
/// §1.8): `remaining` is the entry's `qty`, `price` its line's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RestingOrder {
    pub order_id: i64,
    pub side: u8,
    pub remaining: i64,
    pub price: i64,
}

/// Tag, version and `instr_id` of a spot trade account, before any row of
/// it is read (Invariant 7).
fn check_spot_trade_header(
    bytes: &[u8],
    name: &str,
    tag: AccountType,
    expected_version: u32,
    instr_id: u32,
) -> anyhow::Result<()> {
    ensure!(
        bytes.len() >= SPOT_TRADE_HEADER_LEN,
        "{name} account too short: {} < {SPOT_TRADE_HEADER_LEN}",
        bytes.len()
    );
    let got = (
        read_u32(bytes, 0)?,
        read_u32(bytes, 4)?,
        read_u32(bytes, INSTR_ID_OFFSET)?,
    );
    let want = (tag as u32, expected_version, instr_id);
    ensure!(
        got == want,
        "{name} account (tag, version, instr_id) mismatch: got {got:?}, want {want:?}"
    );
    Ok(())
}

/// Row `index` of a spot trade account: a `T` after the header and the
/// rows before it.
fn spot_trade_row<T: bytemuck::Pod>(bytes: &[u8], name: &str, index: u32) -> anyhow::Result<T> {
    let len = size_of::<T>() as u64;
    let start = SPOT_TRADE_HEADER_LEN as u64 + len * u64::from(index);
    let end = start + len;
    ensure!(
        end <= bytes.len() as u64,
        "{name} row {index} out of range: needs {end} bytes, got {}",
        bytes.len()
    );
    bytemuck::try_pod_read_unaligned::<T>(&bytes[start as usize..end as usize])
        .map_err(|e| anyhow::anyhow!("{name} row {index} read: {e}"))
}

/// The resting orders of client `client_id` on instrument `instr_id` (spec
/// §1.8): per side, from the head entry of `info` (the low u16 of
/// `bids_entry` / `asks_entry`) along `cl_next`, exactly the entry count
/// ([`order_count`]). `Err`: an account whose tag, version or `instr_id` is
/// not the one asked, an entry whose `orig_client_id` is not `client_id` or
/// whose quantity is below zero, an order id the walk meets twice, an entry
/// or a line past its account's end, or `NULL_ORDER` before the count is
/// reached. Entries outside the walk hold stale orders and are not read.
pub fn client_orders(
    info: &SpotClientInfo,
    client_id: u32,
    bid_orders: &[u8],
    ask_orders: &[u8],
    lines: &[u8],
    expected_version: u32,
    instr_id: u32,
) -> anyhow::Result<Vec<RestingOrder>> {
    check_spot_trade_header(
        lines,
        "spot lines",
        AccountType::SpotLines,
        expected_version,
        instr_id,
    )?;
    let sides = [
        (
            0u8,
            info.bids_entry,
            bid_orders,
            AccountType::SpotBidOrders,
            "spot bid orders",
        ),
        (
            1u8,
            info.asks_entry,
            ask_orders,
            AccountType::SpotAskOrders,
            "spot ask orders",
        ),
    ];
    let mut out = Vec::new();
    for (side, entry, orders, tag, name) in sides {
        check_spot_trade_header(orders, name, tag, expected_version, instr_id)?;
        let count = order_count(entry);
        let mut at = entry & 0xFFFF;
        for walked in 0..count {
            ensure!(
                at != NULL_ORDER,
                "{name}: the client's list ends after {walked} of {count} orders"
            );
            let order: Order = spot_trade_row(orders, name, at)?;
            ensure!(
                order.orig_client_id.0 == client_id,
                "{name} entry {at}: orig_client_id {} is not the client's {client_id}",
                order.orig_client_id.0
            );
            ensure!(
                order.qty.value >= 0,
                "{name} entry {at}: quantity {} is below zero",
                order.qty.value
            );
            let line: PxOrders = spot_trade_row(lines, "spot lines", order.line)?;
            out.push(RestingOrder {
                order_id: order.order_id,
                side,
                remaining: order.qty.value,
                price: line.price,
            });
            at = order.cl_next;
        }
    }
    let mut ids: Vec<i64> = out.iter().map(|o| o.order_id).collect();
    ids.sort_unstable();
    if let Some(twice) = ids.windows(2).find(|w| w[0] == w[1]) {
        anyhow::bail!("order {} is in the client's lists twice", twice[0]);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytemuck::Zeroable;
    use drv_models::new_types::client::ClientId;
    use drv_models::state::types::CappedI64;

    fn info(client: u32, avail_asset: i64) -> SpotClientInfo {
        SpotClientInfo {
            client: ClientId(client),
            filled_orders: client + 1,
            bids_entry: 0x0002_0005,
            asks_entry: 0x0001_0009,
            avail_asset_tokens: CappedI64 { value: avail_asset },
            avail_crncy_tokens: CappedI64 {
                value: avail_asset + 1,
            },
            in_orders_asset_tokens: CappedI64 {
                value: avail_asset + 2,
            },
            in_orders_crncy_tokens: CappedI64 {
                value: avail_asset + 3,
            },
            bid_slot: 11,
            ask_slot: 12,
            ..SpotClientInfo::zeroed()
        }
    }

    /// Header `[tag, version, instr_id, slot, asset_token_id, crncy_token_id]`
    /// (u32 LE each), then one 64-byte row per entry of `rows`.
    fn account(tag: u32, version: u32, instr_id: u32, rows: &[SpotClientInfo]) -> Vec<u8> {
        let mut b = Vec::new();
        for v in [tag, version, instr_id, 438_307_779, 1, 2] {
            b.extend_from_slice(&v.to_le_bytes());
        }
        for r in rows {
            b.extend_from_slice(bytemuck::bytes_of(r));
        }
        b
    }

    const TAG: u32 = AccountType::SpotClientInfos as u32;

    #[test]
    fn reads_row_at_temp_id() {
        let bytes = account(
            TAG,
            1,
            0,
            &[info(13, 100), info(65, 2_000), info(7, 30_000)],
        );
        let r = spot_client_info(&bytes, 1, 0, 1).unwrap();
        assert_eq!(r.client, ClientId(65));
        assert_eq!(r.filled_orders, 66);
        assert_eq!((r.bids_entry, r.asks_entry), (0x0002_0005, 0x0001_0009));
        assert_eq!(r.avail_asset_tokens.value, 2_000);
        assert_eq!(r.avail_crncy_tokens.value, 2_001);
        assert_eq!(r.in_orders_asset_tokens.value, 2_002);
        assert_eq!(r.in_orders_crncy_tokens.value, 2_003);
        assert_eq!((r.bid_slot, r.ask_slot), (11, 12));
        assert_eq!(
            spot_client_info(&bytes, 1, 0, 0).unwrap().client,
            ClientId(13)
        );
        assert_eq!(
            spot_client_info(&bytes, 1, 0, 2).unwrap().client,
            ClientId(7)
        );
    }

    #[test]
    fn wrong_tag_version_instr_or_row_out_of_range_hard_errors() {
        let rows = [info(13, 100), info(65, 2_000)];
        let good = account(TAG, 1, 3, &rows);
        assert!(spot_client_info(&good, 1, 3, 1).is_ok());
        // Wrong account type (Instr = 7), wrong version, wrong instrument.
        assert!(spot_client_info(&account(7, 1, 3, &rows), 1, 3, 1).is_err());
        assert!(spot_client_info(&account(TAG, 9, 3, &rows), 1, 3, 1).is_err());
        assert!(spot_client_info(&good, 1, 4, 1).is_err());
        // Row past the end; a row cut by one byte; a header cut short.
        assert!(spot_client_info(&good, 1, 3, 2).is_err());
        assert!(spot_client_info(&good, 1, 3, u32::MAX).is_err());
        assert!(spot_client_info(&good[..good.len() - 1], 1, 3, 1).is_err());
        assert!(spot_client_info(&good[..SPOT_TRADE_HEADER_LEN - 1], 1, 3, 0).is_err());
        // The prefix that ends with the row is enough.
        let slice = &good[..SPOT_TRADE_HEADER_LEN + 64 * 2];
        assert_eq!(
            spot_client_info(slice, 1, 3, 1).unwrap().client,
            ClientId(65)
        );
    }

    const NULL: u32 = NULL_ORDER;

    fn trade_account(tag: AccountType, rows: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(tag as u32).to_le_bytes());
        out.extend_from_slice(&1u32.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes()); // instr_id
        out.extend_from_slice(&[0u8; 12]);
        out.extend_from_slice(rows);
        out
    }

    fn order(order_id: i64, client: u32, qty: i64, line: u32, cl_next: u32) -> Order {
        Order {
            qty: CappedI64 { value: qty },
            order_id,
            orig_client_id: ClientId(client),
            line,
            cl_next,
            ..bytemuck::Zeroable::zeroed()
        }
    }

    fn orders_account(tag: AccountType, entries: &[Order]) -> Vec<u8> {
        trade_account(tag, bytemuck::cast_slice(entries))
    }

    fn lines_account(prices: &[i64]) -> Vec<u8> {
        let lines: Vec<PxOrders> = prices
            .iter()
            .map(|price| PxOrders {
                price: *price,
                ..bytemuck::Zeroable::zeroed()
            })
            .collect();
        trade_account(AccountType::SpotLines, bytemuck::cast_slice(&lines))
    }

    fn entry(head: u32, count: u32) -> u32 {
        head | (count << 16)
    }

    /// Client 7: two bids from entry 2 to entry 1, one ask at entry 0. Bid
    /// entry 0 is another client's, outside the walk.
    fn book() -> (SpotClientInfo, Vec<u8>, Vec<u8>, Vec<u8>) {
        let mut row = info(7, 0);
        row.bids_entry = entry(2, 2);
        row.asks_entry = entry(0, 1);
        let bids = orders_account(
            AccountType::SpotBidOrders,
            &[
                order(900, 8, 1, 0, NULL),
                order(101, 7, 30, 1, NULL),
                order(102, 7, 40, 0, 1),
            ],
        );
        let asks = orders_account(AccountType::SpotAskOrders, &[order(103, 7, 50, 2, NULL)]);
        (row, bids, asks, lines_account(&[990, 980, 1010]))
    }

    #[test]
    fn the_walk_follows_cl_next_from_each_side_s_head_for_the_count() {
        let (row, bids, asks, lines) = book();
        let got = client_orders(&row, 7, &bids, &asks, &lines, 1, 0).expect("walk");
        let o = |order_id, side, remaining, price| RestingOrder {
            order_id,
            side,
            remaining,
            price,
        };
        assert_eq!(
            got,
            [o(102, 0, 40, 990), o(101, 0, 30, 980), o(103, 1, 50, 1010)]
        );
        // The count bounds the walk: with one bid counted, entry 1 is not read.
        let mut one = row;
        one.bids_entry = entry(2, 1);
        let got = client_orders(&one, 7, &bids, &asks, &lines, 1, 0).expect("walk");
        assert_eq!(got, [o(102, 0, 40, 990), o(103, 1, 50, 1010)]);
        // A row with no order reads no entry.
        let mut none = row;
        none.bids_entry = entry(NULL, 0);
        none.asks_entry = entry(NULL, 0);
        assert!(client_orders(&none, 7, &bids, &asks, &lines, 1, 0)
            .expect("walk")
            .is_empty());
    }

    #[test]
    fn an_entry_of_another_client_in_the_walk_is_an_error() {
        let (mut row, bids, asks, lines) = book();
        let err = client_orders(&row, 8, &bids, &asks, &lines, 1, 0).unwrap_err();
        assert!(err.to_string().contains("orig_client_id 7"), "{err}");
        // Entry 0 of the bids is client 8's: a head that lands on it.
        row.bids_entry = entry(0, 1);
        let err = client_orders(&row, 7, &bids, &asks, &lines, 1, 0).unwrap_err();
        assert!(err.to_string().contains("orig_client_id 8"), "{err}");
    }

    /// An entry of the walk whose quantity is below zero is a malformed
    /// account: no order of it is read. Zero and above are read.
    #[test]
    fn an_entry_whose_quantity_is_below_zero_is_an_error() {
        let (row, _, asks, lines) = book();
        let bids_with = |qty| {
            orders_account(
                AccountType::SpotBidOrders,
                &[
                    order(900, 8, 1, 0, NULL),
                    order(101, 7, qty, 1, NULL),
                    order(102, 7, 40, 0, 1),
                ],
            )
        };
        for qty in [-1, i64::MIN] {
            let err = client_orders(&row, 7, &bids_with(qty), &asks, &lines, 1, 0).unwrap_err();
            let want = format!("spot bid orders entry 1: quantity {qty} is below zero");
            assert!(err.to_string().contains(&want), "{err}");
        }
        let got = client_orders(&row, 7, &bids_with(0), &asks, &lines, 1, 0).expect("walk");
        assert_eq!(got[1].remaining, 0);
    }

    /// An order the walk meets twice is a malformed account: a list that
    /// turns back on itself, or one order id under two entries.
    #[test]
    fn an_order_the_walk_meets_twice_is_an_error() {
        // Bid entry 2 names itself as its next; the row counts two bids.
        let (row, _, asks, lines) = book();
        let bids = orders_account(
            AccountType::SpotBidOrders,
            &[
                order(900, 8, 1, 0, NULL),
                order(101, 7, 30, 1, NULL),
                order(102, 7, 40, 0, 2),
            ],
        );
        let err = client_orders(&row, 7, &bids, &asks, &lines, 1, 0).unwrap_err();
        let want = "order 102 is in the client's lists twice";
        assert!(err.to_string().contains(want), "{err}");
        // The ask entry holds the id of a bid.
        let (row, bids, _, lines) = book();
        let asks = orders_account(AccountType::SpotAskOrders, &[order(102, 7, 50, 2, NULL)]);
        let err = client_orders(&row, 7, &bids, &asks, &lines, 1, 0).unwrap_err();
        assert!(err.to_string().contains(want), "{err}");
    }

    #[test]
    fn a_list_that_ends_before_the_count_is_an_error() {
        let (mut row, bids, asks, lines) = book();
        row.bids_entry = entry(2, 3);
        let err = client_orders(&row, 7, &bids, &asks, &lines, 1, 0).unwrap_err();
        assert!(err.to_string().contains("ends after 2 of 3"), "{err}");
    }

    #[test]
    fn an_entry_or_a_line_past_its_account_is_an_error() {
        let (mut row, bids, asks, lines) = book();
        row.bids_entry = entry(3, 1);
        let err = client_orders(&row, 7, &bids, &asks, &lines, 1, 0).unwrap_err();
        assert!(
            err.to_string()
                .contains("spot bid orders row 3 out of range"),
            "{err}"
        );
        let (row, bids, asks, _) = book();
        let short = lines_account(&[990, 980]);
        let err = client_orders(&row, 7, &bids, &asks, &short, 1, 0).unwrap_err();
        assert!(
            err.to_string().contains("spot lines row 2 out of range"),
            "{err}"
        );
    }

    #[test]
    fn an_account_of_another_tag_version_or_instrument_is_an_error() {
        let (row, bids, asks, lines) = book();
        // Each account in another's place.
        assert!(client_orders(&row, 7, &asks, &asks, &lines, 1, 0).is_err());
        assert!(client_orders(&row, 7, &bids, &bids, &lines, 1, 0).is_err());
        assert!(client_orders(&row, 7, &bids, &asks, &bids, 1, 0).is_err());
        // Another version, another instrument.
        assert!(client_orders(&row, 7, &bids, &asks, &lines, 2, 0).is_err());
        assert!(client_orders(&row, 7, &bids, &asks, &lines, 1, 1).is_err());
        // A header cut short.
        assert!(client_orders(&row, 7, &bids[..20], &asks, &lines, 1, 0).is_err());
    }

    #[test]
    fn order_count_is_high_half() {
        assert_eq!(order_count(0x0010_0011), 16);
        assert_eq!(order_count(0x0000_ffff), 0);
        assert_eq!(order_count(0xffff_0000), 0xffff);
    }
}
