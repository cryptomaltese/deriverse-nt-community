//! The unsigned transactions of nine mass replaces (venue instruction 88,
//! `SpotQuotesReplaceV2` with its `MassCancel` flag) as the execution client
//! builds them for a wallet, for an unsigned simulation of each
//! (`simulateTransaction` with `sigVerify` false). It takes no keypair, reads
//! no key, signs nothing and sends nothing: it reads the venue directory, the
//! instrument's lookup table, the instrument account (its best bid and ask)
//! and `getLatestBlockhash`.
//!
//!   cargo run --release --example drv-mass-replace-tx --
//!       --wallet <base58 pubkey> [--rpc-url <url>] [--api-key-file <path>]
//!
//! `--wallet` is the fee payer and the client whose orders each mass replace
//! takes off; `--rpc-url` and `--api-key-file` the endpoint and the file of
//! its key, as for every tool. The instrument is 0 (WSOL/USDC), the one whose
//! minimum quantity is measured.
//!
//! A side of `n` quotes rests `f` behind the touch of its side, `f` equally
//! spaced from 2 % to 8 % (2 % for one quote): a bid at `best bid × (1 − f)`
//! floored to the venue's price step, an ask at `best ask × (1 + f)` raised
//! to it. Every quote is of the venue's minimum quantity of instrument 0 at
//! its own price (`common::resting::instr0_min_qty_raw`: 0.05 at 50 USDC or
//! less, 0.02 above). Each instruction lists its bids first, nearest first.
//!
//! | Case | Venue instructions; bids + asks of each |
//! |---|---|
//! | `n1` | one; 1 + 0 |
//! | `n4` | one; 2 + 2 |
//! | `n12` | one; 6 + 6 |
//! | `n32` | one; 16 + 16 |
//! | `split_20_12` | one; 20 + 12 |
//! | `split_32_0` | one; 32 + 0 |
//! | `split_4_28` | one; 4 + 28 |
//! | `rep16` | two; 8 + 8, the second at each price one step further out (a bid one step lower, an ask one step higher), so it takes the first's 16 orders off |
//! | `rep32` | two; 16 + 16, as `rep16` |
//!
//! One JSON line per case on stdout, `{"case", "bids", "asks", "data_bytes",
//! "tx_bytes", "tx_base64"}`: the bids and the asks of each instruction, the
//! bytes of the venue instructions' data, the bytes of the serialized
//! transaction, and the transaction in base64, its one signature 64 zero
//! bytes. The compute-unit limit and price are the execution client's
//! defaults. On stderr: the endpoint, the instrument, its best bid and ask,
//! the wallet and the blockhash.

use std::process::ExitCode;
use std::str::FromStr;

use anyhow::Context;
use solana_pubkey::Pubkey;

use deriverse_nt::common::consts::{DF, INSTR_SNAPSHOT_LEN};
use deriverse_nt::common::resting::{bid_on_step, instr0_min_qty_raw, spot_price_step_raw};
use deriverse_nt::config::{CliArgs, DeriverseExecClientConfig, Takes};
use deriverse_nt::decode::instr::decode_instr_account;
use deriverse_nt::rpc::SolanaRpc;
use deriverse_nt::tx::accounts::{resolve_directory, resolve_instrument_lut, VenueContext};
use deriverse_nt::tx::build::{PackedQuote, ResolvedLut, TxBuilder};

const USAGE: &str = "drv-mass-replace-tx --wallet <base58 pubkey> \
                     [--rpc-url <url>] [--api-key-file <path>]";
const VALUE_FLAGS: &[(&str, Takes)] = &[("--wallet", Takes::Text)];
/// The instrument of every case: WSOL/USDC, whose minimum quantity
/// `instr0_min_qty_raw` gives.
const INSTR_ID: u32 = 0;
/// The nearest and the farthest quote of a side, bps behind its touch.
const NEAR_BPS: i64 = 200;
const FAR_BPS: i64 = 800;

/// One case: the quotes of each of its venue instructions, in order.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Case {
    name: &'static str,
    instructions: Vec<Vec<PackedQuote>>,
}

/// One line of stdout.
#[derive(serde::Serialize)]
struct Line<'a> {
    case: &'a str,
    bids: usize,
    asks: usize,
    data_bytes: usize,
    tx_bytes: usize,
    tx_base64: String,
}

/// An ask price raised to the venue's price step (an ask is placed at its
/// step's ceiling, spec §1.4).
fn ask_on_step(price_raw: i64) -> i64 {
    let step = i128::from(spot_price_step_raw(price_raw));
    let raised = (i128::from(price_raw) + step - 1) / step * step;
    i64::try_from(raised).unwrap_or(i64::MAX)
}

/// The price of a quote of `side` (0 bid, 1 ask) `bps` behind `touch`, the
/// best price of its side, on the venue's price step: a bid floored to it,
/// an ask raised to it.
fn behind(side: u8, touch: i64, bps: i64) -> i64 {
    if side == 0 {
        let lowered = i128::from(touch) * i128::from(10_000 - bps) / 10_000;
        bid_on_step(i64::try_from(lowered).unwrap_or(0))
    } else {
        let raised = (i128::from(touch) * i128::from(10_000 + bps) + 9_999) / 10_000;
        ask_on_step(i64::try_from(raised).unwrap_or(i64::MAX))
    }
}

/// `n` quotes of `side`, nearest first, `NEAR_BPS` to `FAR_BPS` behind
/// `touch`, equally spaced (`NEAR_BPS` for one), each of the venue's minimum
/// quantity at its price.
fn side_quotes(side: u8, touch: i64, n: usize) -> Vec<PackedQuote> {
    (0..n)
        .map(|i| {
            let bps = match n {
                1 => NEAR_BPS,
                _ => NEAR_BPS + (FAR_BPS - NEAR_BPS) * i as i64 / (n as i64 - 1),
            };
            let price_raw = behind(side, touch, bps);
            PackedQuote {
                side,
                price_raw,
                qty_raw: instr0_min_qty_raw(price_raw),
            }
        })
        .collect()
}

/// `bids` bids under `best_bid`, then `asks` asks over `best_ask`.
fn ladder((best_bid, best_ask): (i64, i64), (bids, asks): (usize, usize)) -> Vec<PackedQuote> {
    let mut quotes = side_quotes(0, best_bid, bids);
    quotes.extend(side_quotes(1, best_ask, asks));
    quotes
}

/// Each quote one step of the venue's price grid further from the touch: a
/// bid one step lower, an ask one step higher, of the venue's minimum
/// quantity at its new price.
fn further_out(quotes: &[PackedQuote]) -> Vec<PackedQuote> {
    quotes
        .iter()
        .map(|q| {
            let price_raw = if q.side == 0 {
                bid_on_step(q.price_raw - 1)
            } else {
                ask_on_step(q.price_raw + 1)
            };
            PackedQuote {
                side: q.side,
                price_raw,
                qty_raw: instr0_min_qty_raw(price_raw),
            }
        })
        .collect()
}

/// The nine cases (module doc) over the touch `(best_bid, best_ask)`.
fn cases(touch: (i64, i64)) -> Vec<Case> {
    let one = [
        ("n1", (1, 0)),
        ("n4", (2, 2)),
        ("n12", (6, 6)),
        ("n32", (16, 16)),
        ("split_20_12", (20, 12)),
        ("split_32_0", (32, 0)),
        ("split_4_28", (4, 28)),
    ]
    .into_iter()
    .map(|(name, sides)| Case {
        name,
        instructions: vec![ladder(touch, sides)],
    });
    let two = [("rep16", (8, 8)), ("rep32", (16, 16))]
        .into_iter()
        .map(|(name, sides)| {
            let first = ladder(touch, sides);
            let second = further_out(&first);
            Case {
                name,
                instructions: vec![first, second],
            }
        });
    one.chain(two).collect()
}

/// The JSON line of `case`: its instructions on `instr_id`, in one unsigned
/// transaction for `builder`'s signer, against `blockhash` and `luts`.
fn case_line(
    builder: &TxBuilder<'_>,
    instr_id: u32,
    case: &Case,
    blockhash: &str,
    luts: &[ResolvedLut],
) -> anyhow::Result<String> {
    let ixs = case
        .instructions
        .iter()
        .map(|quotes| builder.spot_mass_replace_ix(instr_id, quotes))
        .collect::<anyhow::Result<Vec<_>>>()
        .with_context(|| format!("case {}", case.name))?;
    let tx = builder.build_unsigned_tx(&ixs, blockhash, luts)?;
    let first = case.instructions.first().map_or(&[][..], Vec::as_slice);
    let bids = first.iter().filter(|q| q.side == 0).count();
    let line = Line {
        case: case.name,
        bids,
        asks: first.len() - bids,
        data_bytes: ixs.iter().map(|ix| ix.data.len()).sum(),
        tx_bytes: tx.serialize().len(),
        tx_base64: tx.base64(),
    };
    Ok(serde_json::to_string(&line)?)
}

/// The command line and the wallet it names.
fn parse(argv: &[String]) -> anyhow::Result<(CliArgs, Pubkey)> {
    let cli = CliArgs::parse(argv, &[], VALUE_FLAGS, &[])?;
    anyhow::ensure!(
        cli.value("--ws-url").is_none(),
        "--ws-url is not read: this tool opens no websocket"
    );
    let wallet = Pubkey::from_str(cli.required("--wallet")?)
        .map_err(|_| anyhow::anyhow!("--wallet is not a base58 public key"))?;
    Ok((cli, wallet))
}

/// The spot level-0 bid and ask `px` of the instrument, raw `DF` units, from
/// one read of its account.
async fn touch<R: SolanaRpc + ?Sized>(
    rpc: &R,
    account: &Pubkey,
    version: u32,
) -> anyhow::Result<(i64, i64)> {
    let (slot, bytes) = rpc
        .get_account_info(&account.to_string(), Some((0, INSTR_SNAPSHOT_LEN as u64)))
        .await?
        .context("instrument account missing")?;
    let snap = decode_instr_account(&bytes, slot, version)?;
    let bid = snap.spot_bids.top().context("empty bid ladder")?;
    let ask = snap.spot_asks.top().context("empty ask ladder")?;
    Ok((bid.px, ask.px))
}

async fn run(cli: &CliArgs, wallet: Pubkey) -> anyhow::Result<()> {
    let instr_id = INSTR_ID;
    // The execution client's config: its endpoint and its compute budget. No
    // keypair is configured, and none is read.
    let cfg = DeriverseExecClientConfig::default().with_endpoint(&cli.endpoint());
    eprintln!("endpoints: {}", cfg.endpoints()?);
    let rpc = cfg.rpc_client()?;
    let program_id = Pubkey::from_str(&cfg.effective_program_id())?;
    let version = cfg.effective_program_version();
    let dir = resolve_directory(&rpc, &program_id, version).await?;
    let ctx = VenueContext::new(dir, wallet);
    let meta = ctx
        .dir
        .instruments
        .get(&instr_id)
        .with_context(|| format!("instr {instr_id} is not in the venue directory"))?
        .clone();
    let luts = vec![resolve_instrument_lut(&rpc, &meta).await?];
    let (best_bid, best_ask) = touch(&rpc, &meta.account, version).await?;
    let (blockhash, _, _) = rpc.get_latest_blockhash().await?;
    eprintln!(
        "instr {instr_id}: bid {} ask {} | wallet {wallet} | blockhash {blockhash}",
        best_bid as f64 / DF as f64,
        best_ask as f64 / DF as f64
    );
    let builder = TxBuilder {
        ctx: &ctx,
        compute_unit_limit: cfg.compute_unit_limit,
        compute_unit_price_microlamports: cfg.priority_fee_microlamports,
        memo_tag: cfg.memo_tag,
    };
    for case in cases((best_bid, best_ask)) {
        println!(
            "{}",
            case_line(&builder, instr_id, &case, &blockhash, &luts)?
        );
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().collect();
    let (cli, wallet) = match parse(&argv) {
        Ok(parsed) => parsed,
        Err(e) => {
            eprintln!("{e:#}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match run(&cli, wallet).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use base64::Engine as _;
    use deriverse_nt::tx::accounts::{InstrMeta, VenueDirectory};
    use deriverse_nt::tx::build::{quote_ticks, MASS_REPLACE_MAX};

    use super::*;

    /// A best bid of 54.875 and a best ask of 54.885: steps of 0.005.
    const TOUCH: (i64, i64) = (54_875_000_000, 54_885_000_000);
    const QTY_RAW: i64 = 20_000_000;

    fn sides(quotes: &[PackedQuote]) -> (usize, usize) {
        let bids = quotes.iter().filter(|q| q.side == 0).count();
        (bids, quotes.len() - bids)
    }

    #[test]
    fn the_cases_are_nine_each_instruction_bids_first() {
        let got: Vec<(&str, Vec<(usize, usize)>)> = cases(TOUCH)
            .iter()
            .map(|c| (c.name, c.instructions.iter().map(|q| sides(q)).collect()))
            .collect();
        assert_eq!(
            got,
            [
                ("n1", vec![(1, 0)]),
                ("n4", vec![(2, 2)]),
                ("n12", vec![(6, 6)]),
                ("n32", vec![(16, 16)]),
                ("split_20_12", vec![(20, 12)]),
                ("split_32_0", vec![(32, 0)]),
                ("split_4_28", vec![(4, 28)]),
                ("rep16", vec![(8, 8), (8, 8)]),
                ("rep32", vec![(16, 16), (16, 16)]),
            ]
        );
        for case in cases(TOUCH) {
            for quotes in &case.instructions {
                assert!(quotes.len() <= MASS_REPLACE_MAX, "{}", case.name);
                let first_ask = quotes.iter().position(|q| q.side == 1);
                if let Some(at) = first_ask {
                    assert!(quotes[at..].iter().all(|q| q.side == 1), "{}", case.name);
                }
                // 8 % under 54.875 is 50.485: every price is above 50.
                assert!(quotes.iter().all(|q| q.qty_raw == QTY_RAW), "{}", case.name);
            }
        }
    }

    /// The 16 + 16 of `n32`: 2 % to 8 % behind each touch, on the 0.005
    /// step; bids falling, asks rising, every bid under every ask.
    #[test]
    fn each_side_rests_2_to_8_percent_behind_its_touch_on_the_venue_s_step() {
        let n32 = &cases(TOUCH)[3];
        assert_eq!(n32.name, "n32");
        let quotes = &n32.instructions[0];
        let px = |i: usize| quotes[i].price_raw;
        // 54.875 × 0.98 = 53.7775, floored; × 0.92 = 50.485.
        assert_eq!((px(0), px(15)), (53_775_000_000, 50_485_000_000));
        // 54.885 × 1.02 = 55.9827, raised; × 1.08 = 59.2758, raised.
        assert_eq!((px(16), px(31)), (55_985_000_000, 59_280_000_000));
        for case in cases(TOUCH) {
            for quotes in &case.instructions {
                let bids: Vec<i64> = quotes
                    .iter()
                    .filter(|q| q.side == 0)
                    .map(|q| q.price_raw)
                    .collect();
                let asks: Vec<i64> = quotes
                    .iter()
                    .filter(|q| q.side == 1)
                    .map(|q| q.price_raw)
                    .collect();
                assert!(bids.windows(2).all(|w| w[0] > w[1]), "{}", case.name);
                assert!(asks.windows(2).all(|w| w[0] < w[1]), "{}", case.name);
                if let (Some(bid), Some(ask)) = (bids.first(), asks.first()) {
                    assert!(bid < ask, "{}", case.name);
                }
                for q in quotes {
                    assert_eq!(q.price_raw % spot_price_step_raw(q.price_raw), 0);
                }
                assert!(quote_ticks(quotes).is_some(), "{}", case.name);
            }
        }
    }

    /// A best bid of 51: 8 % under is 46.92, where the step is 0.002; every
    /// price is on the step of its own price, every quote is of the venue's
    /// minimum quantity at its price, and the ticks carry them.
    #[test]
    fn a_side_across_50_puts_each_price_on_its_own_step_at_its_own_minimum() {
        let touch = (51_000_000_000, 51_010_000_000);
        let n32 = &cases(touch)[3].instructions[0];
        let bids: Vec<i64> = n32[..16].iter().map(|q| q.price_raw).collect();
        assert_eq!(bids[0], 49_980_000_000);
        assert_eq!(bids[15], 46_920_000_000);
        // Every bid is under 50 (0.05), every ask above it (0.02).
        assert!(n32[..16].iter().all(|q| q.qty_raw == 50_000_000));
        assert!(n32[16..].iter().all(|q| q.qty_raw == QTY_RAW));
        assert!(n32
            .iter()
            .all(|q| q.price_raw % spot_price_step_raw(q.price_raw) == 0));
        assert!(quote_ticks(n32).is_some());
    }

    #[test]
    fn the_second_instruction_of_a_rep_case_is_one_step_further_out() {
        for case in cases(TOUCH)
            .into_iter()
            .filter(|c| c.name.starts_with("rep"))
        {
            let [first, second] = &case.instructions[..] else {
                panic!("{}: two instructions", case.name);
            };
            for (a, b) in first.iter().zip(second) {
                let step = spot_price_step_raw(a.price_raw);
                let moved = if a.side == 0 { -step } else { step };
                assert_eq!(b.price_raw, a.price_raw + moved, "{}", case.name);
                assert_eq!((b.side, b.qty_raw), (a.side, a.qty_raw));
            }
        }
        // Across 50, where the step goes from 0.002 to 0.005 and the minimum
        // quantity from 0.05 to 0.02.
        let q = |side, price_raw| PackedQuote {
            side,
            price_raw,
            qty_raw: QTY_RAW,
        };
        let out: Vec<(i64, i64)> = further_out(&[
            q(0, 50_000_000_000),
            q(0, 50_005_000_000),
            q(1, 49_998_000_000),
            q(1, 50_000_000_000),
        ])
        .iter()
        .map(|q| (q.price_raw, q.qty_raw))
        .collect();
        assert_eq!(
            out,
            [
                (49_998_000_000, 50_000_000),
                (50_000_000_000, 50_000_000),
                (50_000_000_000, 50_000_000),
                (50_005_000_000, 20_000_000)
            ]
        );
    }

    fn key(byte: u8) -> Pubkey {
        Pubkey::new_from_array([byte; 32])
    }

    /// A directory of instrument 0 alone, of made-up addresses.
    fn context() -> VenueContext {
        let meta = InstrMeta {
            instr_id: 0,
            account: key(5),
            asset_token_id: 1,
            crncy_token_id: 2,
            asset_decs: 9,
            crncy_decs: 6,
            maps_address: key(6),
            lut_address: key(7),
        };
        let dir = VenueDirectory {
            program_id: key(1),
            version: 1,
            drvs_authority: key(2),
            root_account: key(3),
            community_account: key(4),
            tokens: BTreeMap::new(),
            instruments: BTreeMap::from([(0, meta)]),
        };
        VenueContext::new(dir, key(9))
    }

    /// Each line is the unsigned transaction of its case's instructions,
    /// with the counts and sizes it states.
    #[test]
    fn a_line_is_the_unsigned_transaction_of_its_case() {
        let ctx = context();
        let builder = TxBuilder {
            ctx: &ctx,
            compute_unit_limit: 400_000,
            compute_unit_price_microlamports: 1_000,
            memo_tag: false,
        };
        let blockhash = bs58::encode([8u8; 32]).into_string();
        for case in cases(TOUCH) {
            let line = case_line(&builder, 0, &case, &blockhash, &[]).expect("a line");
            let got: serde_json::Value = serde_json::from_str(&line).expect("json");
            let ixs: Vec<_> = case
                .instructions
                .iter()
                .map(|q| builder.spot_mass_replace_ix(0, q).expect("built"))
                .collect();
            let tx = builder
                .build_unsigned_tx(&ixs, &blockhash, &[])
                .expect("built");
            let (bids, asks) = sides(&case.instructions[0]);
            let quotes = case.instructions[0].len();
            assert_eq!(got["case"], case.name);
            assert_eq!(got["bids"], bids);
            assert_eq!(got["asks"], asks);
            assert_eq!(got["data_bytes"], (32 + 8 * quotes) * ixs.len());
            assert_eq!(got["tx_base64"], tx.base64());
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(got["tx_base64"].as_str().expect("text"))
                .expect("base64");
            assert_eq!(got["tx_bytes"], bytes.len());
            // One signature, of 64 zero bytes.
            assert_eq!(bytes[0], 1);
            assert!(bytes[1..65].iter().all(|b| *b == 0));
            for ix in &ixs {
                assert!(
                    bytes.windows(ix.data.len()).any(|w| w == ix.data),
                    "{}: an instruction's data in the message",
                    case.name
                );
            }
        }
        let line = case_line(&builder, 3, &cases(TOUCH)[0], &blockhash, &[]);
        assert!(line.is_err(), "an instrument outside the directory");
    }

    fn line(args: &[&str]) -> anyhow::Result<(CliArgs, Pubkey)> {
        let argv: Vec<String> = std::iter::once("drv-mass-replace-tx")
            .chain(args.iter().copied())
            .map(str::to_owned)
            .collect();
        parse(&argv)
    }

    #[test]
    fn the_command_line_takes_a_wallet_and_no_key() {
        let owned = key(9).to_string();
        let wallet = owned.as_str();
        let (_, got) = line(&["--wallet", wallet]).expect("a wallet");
        assert_eq!(got, key(9));
        assert!(line(&["--wallet", wallet, "--rpc-url", "https://rpc.example"]).is_ok());
        for refused in [
            &[][..],
            &["--wallet", "not-a-key"],
            &["--wallet", wallet, "--keypair", "/w/key.json"],
            &["--wallet", wallet, "--ws-url", "wss://rpc.example"],
            // The cases are instrument 0's: its minimum quantity sizes them.
            &["--wallet", wallet, "--instr", "3"],
            &["send", "--wallet", wallet],
        ] {
            assert!(line(refused).is_err(), "{refused:?}");
        }
    }
}
