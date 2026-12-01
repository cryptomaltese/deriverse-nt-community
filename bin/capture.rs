//! Fixture capture, read-only; writes the bytes + a sidecar under
//! tests/fixtures/.
//! - `--account instr` (default; M1a acceptance 3): the WSOL/USDC (instr 0)
//!   account's 2344-byte snapshot region → `instr{i}_mainnet.{bin,json}`.
//! - `--account spot-client-infos` (M1c, spec §1.8): instr `i`'s whole
//!   `SpotClientInfos` account → `spot_client_infos_instr{i}.{bin,json}`.
//!
//! Endpoint flags (every subcommand): `--rpc-url <url>`, `--ws-url <url>`,
//! `--api-key-file <path>` (the key travels as a header, never in a URL).
//! The first line on stderr names the endpoint the run uses.
//!
//! Usage: drv-capture [--account instr|spot-client-infos] [--instr 0]
//!                    [--out-dir tests/fixtures]

use std::str::FromStr;

use solana_pubkey::Pubkey;

use deriverse_nt::common::consts::{INSTR_SNAPSHOT_LEN, PROGRAM_ID, PROGRAM_VERSION};
use deriverse_nt::config::{CliArgs, DeriverseDataClientConfig, Takes};
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::decode::spot::spot_client_info;
use deriverse_nt::rpc::SolanaRpc;
use deriverse_nt::tx::accounts::{resolve_directory, spot_client_infos_address};

/// Where the captures go without `--out-dir`, from the repository's root.
const DEFAULT_OUT_DIR: &str = "tests/fixtures";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::init();
    let cli = CliArgs::parse(
        &std::env::args().collect::<Vec<_>>(),
        &[],
        &[
            ("--account", Takes::OneOf(&["instr", "spot-client-infos"])),
            ("--instr", Takes::U32),
            ("--out-dir", Takes::Text),
        ],
        &[],
    )?;
    let account = cli.value("--account").unwrap_or("instr");
    let instr_id = cli.u32("--instr").unwrap_or(0);
    let out_dir = cli.value("--out-dir").unwrap_or(DEFAULT_OUT_DIR);
    let cfg = DeriverseDataClientConfig::default().with_endpoint(&cli.endpoint());
    eprintln!("endpoints: {}", cfg.endpoints()?);
    let rpc = cfg.rpc_client()?;
    let program_id = Pubkey::from_str(PROGRAM_ID)?;
    let dir = resolve_directory(&rpc, &program_id, PROGRAM_VERSION).await?;
    let meta = dir
        .instruments
        .get(&instr_id)
        .ok_or_else(|| anyhow::anyhow!("instr {instr_id} not found on mainnet"))?;

    if account == "spot-client-infos" {
        let pubkey = spot_client_infos_address(&dir, meta);
        let (slot, bytes) = rpc
            .get_account_info(&pubkey.to_string(), None)
            .await?
            .ok_or_else(|| anyhow::anyhow!("spot client infos account {pubkey} missing"))?;
        // Sanity before writing: tag, version, instr_id and row 0 decode.
        spot_client_info(&bytes, PROGRAM_VERSION, instr_id, 0)?;
        std::fs::write(
            format!("{out_dir}/spot_client_infos_instr{instr_id}.bin"),
            &bytes,
        )?;
        std::fs::write(
            format!("{out_dir}/spot_client_infos_instr{instr_id}.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "len": bytes.len(),
                "instr_id": instr_id,
            }))?,
        )?;
        println!(
            "captured spot client infos of instr {instr_id} ({pubkey}): {} bytes at slot {slot}",
            bytes.len()
        );
        return Ok(());
    }

    let (slot, bytes) = rpc
        .get_account_info(
            &meta.account.to_string(),
            Some((0, INSTR_SNAPSHOT_LEN as u64)),
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("instrument account missing"))?;
    // Sanity before writing: it must decode with a two-sided spot book.
    let snap = decode_instr_account(&bytes, slot, PROGRAM_VERSION)?;
    anyhow::ensure!(
        snap.spot_bids.len > 0 && snap.spot_asks.len > 0,
        "captured book is one-sided; re-run during active quoting"
    );
    std::fs::write(format!("{out_dir}/instr{instr_id}_mainnet.bin"), &bytes)?;
    std::fs::write(
        format!("{out_dir}/instr{instr_id}_mainnet.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "pubkey": meta.account.to_string(),
            "slot": slot,
            "len": bytes.len(),
            "asset_decs": meta.asset_decs,
        }))?,
    )?;
    println!(
        "captured instr {instr_id}: {} bytes at slot {slot}; spot TOB raw bid={} ask={}",
        bytes.len(),
        snap.spot_bids.top().unwrap().px,
        snap.spot_asks.top().unwrap().px,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    /// The default named the crate's directory in the repository it left.
    #[test]
    fn the_default_out_dir_is_a_directory_of_this_repository() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(super::DEFAULT_OUT_DIR);
        assert!(dir.is_dir(), "{} is no directory", dir.display());
    }
}
