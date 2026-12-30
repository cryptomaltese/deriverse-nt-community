//! One-time venue setup: client primary/community
//! account init + spot USDC Deposit — both ride the SAME first-deposit
//! instruction (kit buildDepositInstruction exists=false creates the client
//! accounts + client LUT; exists=true just deposits).
//!
//! Subcommands:
//!   keygen  --keypair <path>              — generate hot wallet (prints PUBKEY ONLY)
//!   check   --keypair <path>              — SOL + USDC ATA + client account status
//!   init-deposit --keypair <path> --usdc <amount> — build/sign/send/confirm
//!
//! Endpoint flags (every subcommand): `--rpc-url <url>`, `--ws-url <url>`,
//! `--api-key-file <path>` (the key travels as a header, never in a URL).
//!
//! SECRETS: key bytes never leave process memory; only the pubkey and the
//! keypair PATH are ever printed (Invariant 10).

use std::io::Write as _;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;

use ed25519_dalek::SigningKey;
use solana_pubkey::Pubkey;

use deriverse_nt::common::consts::{TOKEN_PROGRAM, USDC_MINT};
use deriverse_nt::config::{CliArgs, DeriverseExecClientConfig, Takes};
use deriverse_nt::rpc::{DeriverseRpcClient, SolanaRpc};
use deriverse_nt::tx::accounts::{associated_token_address, resolve_directory, VenueContext};
use deriverse_nt::tx::build::{DepositArgs, TxBuilder};
use deriverse_nt::tx::keys::{load_signing_key, signer_pubkey};
use deriverse_nt::tx::send::{SubmitOutcome, TxSender, Wakes};

async fn context(
    cfg: &DeriverseExecClientConfig,
    rpc: &DeriverseRpcClient,
    signer: Pubkey,
) -> anyhow::Result<VenueContext> {
    let program_id = Pubkey::from_str(&cfg.effective_program_id())?;
    let dir = resolve_directory(rpc, &program_id, cfg.effective_program_version()).await?;
    Ok(VenueContext::new(dir, signer))
}

/// SPL token account amount (u64 LE at offset 64 of the 165-byte layout).
async fn ata_balance(rpc: &DeriverseRpcClient, ata: &Pubkey) -> anyhow::Result<Option<u64>> {
    match rpc
        .get_account_info(&ata.to_string(), Some((64, 8)))
        .await?
    {
        None => Ok(None),
        Some((_slot, bytes)) => {
            anyhow::ensure!(bytes.len() == 8, "token amount slice");
            Ok(Some(u64::from_le_bytes(bytes.try_into().expect("8 bytes"))))
        }
    }
}

/// Writes `text` to a new file at `path` that its owner alone can read,
/// and first makes the directories of `path` that do not exist, their
/// owner's alone too. `Err` when the file exists.
fn write_key_file(path: &Path, text: &str) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
    if let Some(dir) = path.parent() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)?
        .write_all(text.as_bytes())
}

/// The slot a first deposit derives its lookup table from: the one before
/// `slot`. `Err` for slot 0, and for a slot the instruction's `u32` does not
/// hold.
fn lut_slot(slot: u64) -> anyhow::Result<u32> {
    slot.checked_sub(1)
        .and_then(|before| u32::try_from(before).ok())
        .ok_or_else(|| anyhow::anyhow!("the endpoint's slot {slot} gives no lookup-table slot"))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let cli = CliArgs::parse(
        &std::env::args().collect::<Vec<_>>(),
        &["keygen", "check", "init-deposit"],
        &[("--keypair", Takes::Text), ("--usdc", Takes::Number)],
        &[],
    )?;
    let cmd = cli.subcommand();
    let keypair_path = cli.required("--keypair")?;
    let cfg = DeriverseExecClientConfig {
        keypair_path: Some(keypair_path.into()),
        // This tool asks `--rpc-url` alone.
        fallback_rpc_url: None,
        ..Default::default()
    }
    .with_endpoint(&cli.endpoint());
    eprintln!("endpoints: {}", cfg.endpoints()?);
    match cmd {
        "keygen" => {
            anyhow::ensure!(
                !std::path::Path::new(keypair_path).exists(),
                "{keypair_path} already exists — refusing to overwrite"
            );
            let mut seed = [0u8; 32];
            getrandom::getrandom(&mut seed).map_err(|e| anyhow::anyhow!("entropy: {e}"))?;
            let key = SigningKey::from_bytes(&seed);
            let mut file_bytes = Vec::with_capacity(64);
            file_bytes.extend_from_slice(&seed);
            file_bytes.extend_from_slice(&key.verifying_key().to_bytes());
            let json = serde_json::to_string(&file_bytes)?;
            write_key_file(Path::new(keypair_path), &json)
                .map_err(|e| anyhow::anyhow!("{keypair_path}: {e}"))?;
            println!("pubkey: {}", signer_pubkey(&key));
        }
        "check" => {
            let key = load_signing_key(Path::new(keypair_path))?;
            let signer = signer_pubkey(&key);
            let rpc = cfg.rpc_client()?;
            let ctx = context(&cfg, &rpc, signer).await?;
            let sol = rpc.get_balance(&signer.to_string()).await? as f64 / 1e9;
            let usdc_mint = Pubkey::from_str(USDC_MINT)?;
            let ata =
                associated_token_address(&signer, &Pubkey::from_str(TOKEN_PROGRAM)?, &usdc_mint);
            let usdc = ata_balance(&rpc, &ata).await?;
            let client_primary_exists = rpc
                .get_account_info(&ctx.client_primary.to_string(), Some((0, 8)))
                .await?
                .is_some();
            println!("signer: {signer}");
            println!("sol: {sol}");
            match usdc {
                Some(raw) => println!("usdc (ata): {}", raw as f64 / 1e6),
                None => println!("usdc (ata): NO ATA (fund the wallet with USDC first)"),
            }
            println!(
                "client_primary: {}",
                if client_primary_exists {
                    "EXISTS"
                } else {
                    "MISSING (setup will create it)"
                }
            );
        }
        "init-deposit" => {
            let usdc_amount = cli
                .f64("--usdc")
                .ok_or_else(|| anyhow::anyhow!("missing required --usdc <value>"))?;
            anyhow::ensure!(
                usdc_amount > 0.0 && usdc_amount <= 11.0,
                "budget cap: 0 < usdc <= 11"
            );
            let key = load_signing_key(Path::new(keypair_path))?;
            let signer = signer_pubkey(&key);
            let rpc = Arc::new(cfg.rpc_client()?);
            let ctx = context(&cfg, rpc.as_ref(), signer).await?;
            // USDC token id = instr 0's crncy token (no hardcoded registry ids).
            let instr0 = ctx
                .dir
                .instruments
                .get(&0)
                .ok_or_else(|| anyhow::anyhow!("no instr 0"))?;
            let token_id = instr0.crncy_token_id;
            let token = ctx
                .dir
                .tokens
                .get(&token_id)
                .ok_or_else(|| anyhow::anyhow!("no crncy token"))?;
            anyhow::ensure!(
                token.mint == Pubkey::from_str(USDC_MINT)?,
                "instr 0 crncy mint is not USDC — refusing (got {})",
                token.mint
            );
            let exists = rpc
                .get_account_info(&ctx.client_primary.to_string(), Some((0, 8)))
                .await?
                .is_some();
            let lut_slot = if exists {
                0
            } else {
                lut_slot(rpc.get_slot().await?)?
            };
            let builder = TxBuilder {
                ctx: &ctx,
                compute_unit_limit: cfg.compute_unit_limit,
                compute_unit_price_microlamports: cfg.priority_fee_microlamports,
                memo_tag: cfg.memo_tag,
            };
            let ix = builder.deposit_ix(&DepositArgs {
                token_id,
                amount: usdc_amount,
                deposit_all: false,
                exists,
                lut_slot,
                custom_id: 0,
            })?;
            let (blockhash, lvbh, _) = rpc.get_latest_blockhash().await?;
            // First deposit touches no instrument accounts ⇒ no LUTs needed.
            let tx = builder.build_signed_tx(&[ix], &key, &blockhash, &[])?;
            println!(
                "sending deposit (exists={exists}) sig={}",
                tx.signature_base58()
            );
            let sender = TxSender {
                rpc: Arc::clone(&rpc),
                send_rpc: Arc::clone(&rpc),
                fallback: None,
                poll_interval_ms: cfg.signature_poll_interval_ms,
                wakes: Wakes::default(),
            };
            match sender.submit_and_confirm(&tx, lvbh).await {
                SubmitOutcome::Confirmed {
                    slot, logs, err, ..
                } => {
                    for line in &logs {
                        println!("  {line}");
                    }
                    if let Some(err) = err {
                        anyhow::bail!(
                            "deposit landed at slot {slot} but the program FAILED: {err} — \
                             no state change (atomic tx); safe to retry once"
                        );
                    }
                    println!("CONFIRMED at slot {slot}; {} log lines", logs.len());
                }
                SubmitOutcome::Expired => {
                    anyhow::bail!("deposit tx EXPIRED — safe to retry once, then stop")
                }
                SubmitOutcome::Rejected { reason, .. } => {
                    anyhow::bail!("deposit REJECTED: {reason}")
                }
            }
        }
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{lut_slot, write_key_file};

    /// `keygen` makes the missing directories of its path, keeps an
    /// existing file, and leaves the key to its owner alone.
    #[test]
    fn a_key_file_is_written_into_directories_it_makes_and_never_over_another() {
        use std::os::unix::fs::PermissionsExt as _;
        let root = std::env::temp_dir().join(format!("drv-setup-keygen-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let path = root.join("config/deriverse/hot.json");
        write_key_file(&path, "[1]").expect("written");
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "[1]");
        let mode = |p: &std::path::Path| {
            std::fs::metadata(p).expect("metadata").permissions().mode() & 0o777
        };
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(path.parent().expect("directory")), 0o700);
        assert!(write_key_file(&path, "[2]").is_err());
        assert_eq!(std::fs::read_to_string(&path).expect("read"), "[1]");
        std::fs::remove_dir_all(&root).expect("removed");
    }

    /// Slot 0 has none before it, and the instruction holds a `u32`: the
    /// subtraction overflowed on the first and the cast wrapped past the
    /// second.
    #[test]
    fn the_lookup_table_slot_is_the_one_before_or_an_error() {
        assert_eq!(lut_slot(476_390_274).expect("a slot"), 476_390_273);
        assert!(lut_slot(0).is_err());
        assert!(lut_slot(u64::from(u32::MAX) + 2).is_err());
    }
}
