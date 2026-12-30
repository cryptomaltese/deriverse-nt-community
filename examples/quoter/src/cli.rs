//! The command line: `drv-quoter <command> [--flag <value>]… [--cancel-resting]`,
//! parsed by the adapter's `CliArgs` (every flag written with a space before
//! its value; the endpoint flags `--rpc-url`, `--ws-url`, `--api-key-file` on
//! every command but `draw`; the send endpoint's flags `--send-rpc-url`,
//! `--send-api-key-file` and the fallback endpoint's `--fallback-rpc-url`,
//! `--fallback-api-key-file`, `--fallback-after-ms` on the commands that
//! send).

use std::path::PathBuf;

use deriverse_nt::common::resting::spot_price_step_raw;
use deriverse_nt::config::{CliArgs, EndpointArgs, Takes};
use deriverse_nt::tx::build::{price_to_raw, qty_to_raw};

use crate::config::MIN_QTY_SOL;
use crate::ladder::{Side, Venue};

pub const USAGE: &str = "drv-quoter dry-run --config <toml>\n\
     drv-quoter run --config <toml> --keypair <path> [--cancel-resting]\n\
     drv-quoter rebalance --config <toml> --keypair <path>\n\
     drv-quoter cancel-all --keypair <path>\n\
     drv-quoter draw --centre <price> --bid <near>,<far>,<tilt>,<budget>,<count> \
     --ask <near>,<far>,<tilt>,<budget>,<count> \
     [--price-step <price>] [--min-size <qty>] [--size-step <qty>]\n\
     (each but draw also takes --rpc-url <url> --ws-url <url> --api-key-file <path>;\n\
     run, rebalance and cancel-all also --send-rpc-url <url> --send-api-key-file <path>\n\
     --fallback-rpc-url <url>|none --fallback-api-key-file <path> --fallback-after-ms <ms>)";

const SUBCOMMANDS: &[&str] = &["dry-run", "run", "rebalance", "cancel-all", "draw"];
const VALUE_FLAGS: &[(&str, Takes)] = &[
    ("--config", Takes::Text),
    ("--keypair", Takes::Text),
    ("--send-rpc-url", Takes::Text),
    ("--send-api-key-file", Takes::Text),
    ("--fallback-rpc-url", Takes::Text),
    ("--fallback-api-key-file", Takes::Text),
    ("--fallback-after-ms", Takes::Number),
    ("--centre", Takes::Number),
    ("--bid", Takes::Text),
    ("--ask", Takes::Text),
    ("--price-step", Takes::Number),
    ("--min-size", Takes::Number),
    ("--size-step", Takes::Number),
];
const SWITCHES: &[&str] = &["--cancel-resting"];

/// `draw`'s decimals: WSOL's (the asset) and USDC's (the quote currency).
pub const ASSET_DECS: u32 = 9;
pub const CRNCY_DECS: u32 = 6;
/// `draw`'s size step when `--size-step` is not given, SOL.
pub const DRAW_SIZE_STEP_SOL: f64 = 0.000_001;

/// The `--fallback-rpc-url` that means no fallback endpoint.
pub const NO_FALLBACK: &str = "none";

/// The send and fallback endpoints' flags: the execution client's
/// `send_rpc_url` (`--send-rpc-url <url>`), `send_api_key_path`
/// (`--send-api-key-file <path>`), `fallback_rpc_url` (`--fallback-rpc-url
/// <url>`, [`NO_FALLBACK`] for none), `fallback_api_key_path`
/// (`--fallback-api-key-file <path>`) and `fallback_after_ms`
/// (`--fallback-after-ms <ms>`). An absent flag leaves the adapter's default.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SendArgs {
    pub rpc_url: Option<String>,
    pub api_key_path: Option<PathBuf>,
    pub fallback_rpc_url: Option<String>,
    pub fallback_api_key_path: Option<PathBuf>,
    pub fallback_after_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Command {
    DryRun {
        config: PathBuf,
    },
    Run {
        config: PathBuf,
        keypair: PathBuf,
        cancel_resting: bool,
    },
    Rebalance {
        config: PathBuf,
        keypair: PathBuf,
    },
    CancelAll {
        keypair: PathBuf,
    },
    /// Raw values: `centre` × `DF`; the bid's budget in USDC units, the
    /// ask's in nano-SOL.
    Draw {
        centre: i64,
        bid: Side,
        ask: Side,
        venue: Venue,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub struct Parsed {
    pub command: Command,
    pub endpoint: EndpointArgs,
    pub send: SendArgs,
}

/// `argv` as the process got it. Each command takes its own flags only.
pub fn parse(argv: &[String]) -> anyhow::Result<Parsed> {
    let cli = CliArgs::parse(argv, SUBCOMMANDS, VALUE_FLAGS, SWITCHES)?;
    let name = cli.subcommand();
    // The flags this command takes, each with whether it is required.
    let takes: &[(&str, bool)] = match name {
        "dry-run" => &[("--config", true)],
        "run" => &[
            ("--config", true),
            ("--keypair", true),
            ("--cancel-resting", false),
            ("--send-rpc-url", false),
            ("--send-api-key-file", false),
            ("--fallback-rpc-url", false),
            ("--fallback-api-key-file", false),
            ("--fallback-after-ms", false),
        ],
        "rebalance" => &[
            ("--config", true),
            ("--keypair", true),
            ("--send-rpc-url", false),
            ("--send-api-key-file", false),
            ("--fallback-rpc-url", false),
            ("--fallback-api-key-file", false),
            ("--fallback-after-ms", false),
        ],
        "cancel-all" => &[
            ("--keypair", true),
            ("--send-rpc-url", false),
            ("--send-api-key-file", false),
            ("--fallback-rpc-url", false),
            ("--fallback-api-key-file", false),
            ("--fallback-after-ms", false),
        ],
        "draw" => &[
            ("--centre", true),
            ("--bid", true),
            ("--ask", true),
            ("--price-step", false),
            ("--min-size", false),
            ("--size-step", false),
        ],
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
    anyhow::ensure!(
        name != "draw" || cli.endpoint() == EndpointArgs::default(),
        "draw takes no endpoint flag"
    );
    let given = |flag: &str| {
        if flag == "--cancel-resting" {
            cli.switch(flag)
        } else {
            cli.value(flag).is_some()
        }
    };
    let flags = VALUE_FLAGS
        .iter()
        .map(|(f, _)| *f)
        .chain(SWITCHES.iter().copied());
    for flag in flags {
        match takes.iter().find(|(f, _)| *f == flag) {
            None => anyhow::ensure!(!given(flag), "{name} does not take {flag}"),
            Some((_, true)) => anyhow::ensure!(given(flag), "{name} needs {flag} <value>"),
            Some((_, false)) => {}
        }
    }
    let fallback_after_ms = cli
        .value("--fallback-after-ms")
        .map(|ms| ms.parse::<u64>())
        .transpose()
        .map_err(|_| anyhow::anyhow!("--fallback-after-ms needs a whole number of ms"))?;
    let path = |flag: &str| PathBuf::from(cli.value(flag).unwrap_or_default());
    let command = match name {
        "dry-run" => Command::DryRun {
            config: path("--config"),
        },
        "run" => Command::Run {
            config: path("--config"),
            keypair: path("--keypair"),
            cancel_resting: cli.switch("--cancel-resting"),
        },
        "rebalance" => Command::Rebalance {
            config: path("--config"),
            keypair: path("--keypair"),
        },
        "draw" => {
            let centre = price_to_raw(cli.f64("--centre").unwrap_or_default());
            anyhow::ensure!(centre > 0, "--centre needs a price > 0");
            let sol =
                |flag: &str, default: f64| qty_to_raw(cli.f64(flag).unwrap_or(default), ASSET_DECS);
            Command::Draw {
                centre,
                bid: side("--bid", cli.value("--bid").unwrap_or_default(), CRNCY_DECS)?,
                ask: side("--ask", cli.value("--ask").unwrap_or_default(), ASSET_DECS)?,
                venue: Venue {
                    price_step: cli
                        .f64("--price-step")
                        .map_or_else(|| spot_price_step_raw(centre), price_to_raw),
                    size_step: sol("--size-step", DRAW_SIZE_STEP_SOL),
                    min_size: sol("--min-size", MIN_QTY_SOL),
                    asset_decs: ASSET_DECS,
                    crncy_decs: CRNCY_DECS,
                },
            }
        }
        _ => Command::CancelAll {
            keypair: path("--keypair"),
        },
    };
    Ok(Parsed {
        command,
        endpoint: cli.endpoint(),
        send: SendArgs {
            rpc_url: cli.value("--send-rpc-url").map(str::to_string),
            api_key_path: cli.value("--send-api-key-file").map(PathBuf::from),
            fallback_rpc_url: cli.value("--fallback-rpc-url").map(str::to_string),
            fallback_api_key_path: cli.value("--fallback-api-key-file").map(PathBuf::from),
            fallback_after_ms,
        },
    })
}

/// `draw`'s `<near>,<far>,<tilt>,<budget>,<count>` given to `flag`: four
/// whole numbers and a budget ≥ 0 in display units, made raw at `decs`
/// decimals. The error does not echo the value.
fn side(flag: &str, text: &str, decs: u32) -> anyhow::Result<Side> {
    let refused =
        || anyhow::anyhow!("{flag} needs <near>,<far>,<tilt>,<budget>,<count> (budget ≥ 0)");
    let fields: Vec<&str> = text.split(',').collect();
    let [near, far, tilt, budget, count] = fields.as_slice() else {
        return Err(refused());
    };
    let whole = |v: &str| v.parse::<u32>().map_err(|_| refused());
    let budget = budget
        .parse::<f64>()
        .ok()
        .filter(|b| b.is_finite() && *b >= 0.0)
        .ok_or_else(refused)?;
    Ok(Side {
        near: whole(near)?,
        far: whole(far)?,
        tilt: whole(tilt)?,
        budget: qty_to_raw(budget, decs),
        count: whole(count)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(args: &[&str]) -> anyhow::Result<Command> {
        let argv: Vec<String> = ["drv-quoter"]
            .iter()
            .chain(args)
            .map(|s| (*s).to_owned())
            .collect();
        parse(&argv).map(|p| p.command)
    }

    #[test]
    fn each_command_reads_its_flags() {
        assert_eq!(
            line(&["dry-run", "--config", "c.toml"]).expect("dry-run"),
            Command::DryRun {
                config: "c.toml".into()
            }
        );
        assert_eq!(
            line(&["run", "--config", "c.toml", "--keypair", "/k.json"]).expect("run"),
            Command::Run {
                config: "c.toml".into(),
                keypair: "/k.json".into(),
                cancel_resting: false
            }
        );
        assert_eq!(
            line(&[
                "run",
                "--cancel-resting",
                "--config",
                "c.toml",
                "--keypair",
                "/k.json"
            ])
            .expect("run"),
            Command::Run {
                config: "c.toml".into(),
                keypair: "/k.json".into(),
                cancel_resting: true
            }
        );
        assert_eq!(
            line(&["rebalance", "--config", "c.toml", "--keypair", "/k.json"]).expect("rebalance"),
            Command::Rebalance {
                config: "c.toml".into(),
                keypair: "/k.json".into()
            }
        );
        assert_eq!(
            line(&["cancel-all", "--keypair", "/k.json"]).expect("cancel-all"),
            Command::CancelAll {
                keypair: "/k.json".into()
            }
        );
    }

    #[test]
    fn the_endpoint_flags_reach_every_command() {
        let argv: Vec<String> = [
            "drv-quoter",
            "cancel-all",
            "--keypair",
            "/k.json",
            "--rpc-url",
            "https://rpc.example",
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let p = parse(&argv).expect("parses");
        assert_eq!(p.endpoint.rpc_url.as_deref(), Some("https://rpc.example"));
    }

    /// The send and fallback endpoints' flags reach each command that
    /// sends; `dry-run` sends nothing and refuses them.
    #[test]
    fn the_send_endpoint_flags_reach_every_command_that_sends() {
        let send = [
            "--send-rpc-url",
            "https://send.example",
            "--send-api-key-file",
            "/k/send-key",
            "--fallback-rpc-url",
            "https://spare.example",
            "--fallback-api-key-file",
            "/k/spare-key",
            "--fallback-after-ms",
            "750",
        ];
        for command in [
            &["run", "--config", "c.toml", "--keypair", "/k.json"][..],
            &["rebalance", "--config", "c.toml", "--keypair", "/k.json"],
            &["cancel-all", "--keypair", "/k.json"],
        ] {
            let argv: Vec<String> = ["drv-quoter"]
                .iter()
                .chain(command)
                .chain(&send)
                .map(|s| (*s).to_owned())
                .collect();
            let p = parse(&argv).expect("parses");
            assert_eq!(
                p.send,
                SendArgs {
                    rpc_url: Some("https://send.example".to_owned()),
                    api_key_path: Some("/k/send-key".into()),
                    fallback_rpc_url: Some("https://spare.example".to_owned()),
                    fallback_api_key_path: Some("/k/spare-key".into()),
                    fallback_after_ms: Some(750),
                },
                "{command:?}"
            );
            assert_eq!(p.endpoint, EndpointArgs::default(), "{command:?}");
        }
        let argv: Vec<String> = ["drv-quoter", "cancel-all", "--keypair", "/k.json"]
            .iter()
            .map(|s| (*s).to_owned())
            .collect();
        assert_eq!(parse(&argv).expect("parses").send, SendArgs::default());
        for flag in [
            "--send-rpc-url",
            "--send-api-key-file",
            "--fallback-rpc-url",
            "--fallback-api-key-file",
            "--fallback-after-ms",
        ] {
            let e = line(&["dry-run", "--config", "c.toml", flag, "1"]).expect_err("refused");
            assert_eq!(e.to_string(), format!("dry-run does not take {flag}"));
        }
        let half = [
            "cancel-all",
            "--keypair",
            "/k.json",
            "--fallback-after-ms",
            "1.5",
        ];
        assert!(line(&half).is_err(), "a part of a millisecond");
    }

    #[test]
    fn a_missing_or_foreign_flag_is_refused() {
        for refused in [
            &["dry-run"][..],
            &["dry-run", "--config", "c.toml", "--keypair", "/k.json"],
            &["dry-run", "--config", "c.toml", "--cancel-resting"],
            &["run", "--config", "c.toml"],
            &["run", "--keypair", "/k.json"],
            &[
                "run",
                "--config",
                "c.toml",
                "--keypair",
                "/k",
                "--usdc",
                "1",
            ],
            &["rebalance", "--config", "c.toml"],
            &[
                "rebalance",
                "--config",
                "c",
                "--keypair",
                "/k",
                "--cancel-resting",
            ],
            &["deposit", "--usdc", "10", "--keypair", "/k"],
            &["cancel-all"],
            &["cancel-all", "--keypair", "/k", "--config", "c.toml"],
            &["cancel-all", "--keypair", "/k", "--cancel-resting"],
            &["withdraw", "--keypair", "/k"],
            &["run", "--config=c.toml", "--keypair", "/k"],
        ] {
            assert!(line(refused).is_err(), "{refused:?}");
        }
    }

    /// Display units made raw: the centre × 10⁹, the bid's budget in USDC
    /// units, the ask's in nano-SOL; the step of the centre, a minimum of
    /// 0.02 and a size step of 0.000001 by default.
    #[test]
    fn draw_takes_a_centre_and_two_sides() {
        let draw = ["draw", "--centre", "55.002", "--bid", "1,16,10000,40,16"];
        let ask = ["--ask", "3,40,11000,0.32,16"];
        let bid = Side {
            near: 1,
            far: 16,
            tilt: 10_000,
            budget: 40_000_000,
            count: 16,
        };
        let ask_side = Side {
            near: 3,
            far: 40,
            tilt: 11_000,
            budget: 320_000_000,
            count: 16,
        };
        let venue = Venue {
            price_step: 5_000_000,
            size_step: 1_000,
            min_size: 20_000_000,
            asset_decs: 9,
            crncy_decs: 6,
        };
        let args: Vec<&str> = draw.iter().chain(&ask).copied().collect();
        assert_eq!(
            line(&args).expect("draw"),
            Command::Draw {
                centre: 55_002_000_000,
                bid,
                ask: ask_side,
                venue,
            }
        );
        let given = [
            "--price-step",
            "0.002",
            "--min-size",
            "0.01",
            "--size-step",
            "0.001",
        ];
        let args: Vec<&str> = draw.iter().chain(&ask).chain(&given).copied().collect();
        assert_eq!(
            line(&args).expect("draw"),
            Command::Draw {
                centre: 55_002_000_000,
                bid,
                ask: ask_side,
                venue: Venue {
                    price_step: 2_000_000,
                    size_step: 1_000_000,
                    min_size: 10_000_000,
                    ..venue
                },
            }
        );
    }

    #[test]
    fn draw_refuses_a_malformed_side_and_the_flags_of_other_commands() {
        let draw = |centre: &str, bid: &str, extra: &[&str]| {
            let args: Vec<&str> = [
                "draw",
                "--centre",
                centre,
                "--bid",
                bid,
                "--ask",
                "1,4,0,0.1,4",
            ]
            .iter()
            .chain(extra)
            .copied()
            .collect();
            line(&args)
        };
        assert!(draw("55", "1,4,0,10,4", &[]).is_ok());
        for bid in [
            "1,4,0,10",
            "1,4,0,10,4,4",
            "1,4,0,-1,4",
            "1,4,0,inf,4",
            "1,-4,0,10,4",
        ] {
            let e = draw("55", bid, &[]).expect_err(bid);
            assert_eq!(
                e.to_string(),
                "--bid needs <near>,<far>,<tilt>,<budget>,<count> (budget ≥ 0)"
            );
        }
        for centre in ["0", "-55"] {
            let e = draw(centre, "1,4,0,10,4", &[]).expect_err(centre);
            assert_eq!(e.to_string(), "--centre needs a price > 0");
        }
        for flag in ["--rpc-url", "--ws-url", "--api-key-file"] {
            let e = draw("55", "1,4,0,10,4", &[flag, "x"]).expect_err(flag);
            assert_eq!(e.to_string(), "draw takes no endpoint flag");
        }
        let e = draw("55", "1,4,0,10,4", &["--keypair", "/k"]).expect_err("keypair");
        assert_eq!(e.to_string(), "draw does not take --keypair");
        assert!(line(&["draw", "--centre", "55", "--bid", "1,4,0,10,4"]).is_err());
        let e = line(&["cancel-all", "--keypair", "/k", "--centre", "55"]).expect_err("centre");
        assert_eq!(e.to_string(), "cancel-all does not take --centre");
    }
}
