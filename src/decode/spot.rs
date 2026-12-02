//! Spot client-info decode (spec §1.8, §2.2): a `SpotClientInfos` account
//! (`AccountType` 12, one per spot instrument) is a 24-byte
//! `SpotTradeAccountHeader` (drv-models `spots/spot_account_header.rs`)
//! followed by 64-byte `SpotClientInfo` rows (`spots/spot_infos.rs:29–41`),
//! row `temp_id` at offset `24 + 64·temp_id`. Tag, version, `instr_id` and
//! the row bound are verified before any field read (Invariant 7).

use std::mem::{offset_of, size_of};

use anyhow::{bail, ensure};
use drv_models::state::spots::spot_account_header::SPOT_TRADE_ACCOUNT_HEADER_SIZE;
use drv_models::state::spots::spot_infos::SpotClientInfo;
// At the pinned tag v0.2.74 the enum lives under the
// `account_type` submodule, not directly in `types` (types.rs:77/:118).
use drv_models::state::types::account_type::AccountType;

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

/// The length of the `SpotClientInfos` prefix that ends with row `temp_id`:
/// the `data_slice = (0, spot_client_info_end(temp_id))` read of that row.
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
        // The data_slice (0, 24 + 64·(temp_id + 1)) holds exactly the row.
        let slice = &good[..SPOT_TRADE_HEADER_LEN + 64 * 2];
        assert_eq!(
            spot_client_info(slice, 1, 3, 1).unwrap().client,
            ClientId(65)
        );
    }

    #[test]
    fn order_count_is_high_half() {
        assert_eq!(order_count(0x0010_0011), 16);
        assert_eq!(order_count(0x0000_ffff), 0);
        assert_eq!(order_count(0xffff_0000), 0xffff);
    }
}
