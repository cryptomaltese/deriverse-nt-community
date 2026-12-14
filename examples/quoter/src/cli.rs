//! The command line: `drv-quoter <command> [--flag <value>]… [--cancel-resting]`,
//! parsed by the adapter's `CliArgs` (every flag written with a space before
//! its value; the endpoint flags `--rpc-url`, `--ws-url`, `--api-key-file` on
//! every command; the send endpoint's flags `--send-rpc-url`,
//! `--send-api-key-file` on the commands that send).

use std::path::PathBuf;

use deriverse_nt::config::{CliArgs, EndpointArgs, Takes};

pub const USAGE: &str = "drv-quoter dry-run --config <toml>\n\
     drv-quoter run --config <toml> --keypair <path> [--cancel-resting]\n\
     drv-quoter rebalance --config <toml> --keypair <path>\n\
     drv-quoter cancel-all --keypair <path>\n\
     (each also takes --rpc-url <url> --ws-url <url> --api-key-file <path>;\n\
     run, rebalance and cancel-all also --send-rpc-url <url> --send-api-key-file <path>)";

const SUBCOMMANDS: &[&str] = &["dry-run", "run", "rebalance", "cancel-all"];
const VALUE_FLAGS: &[(&str, Takes)] = &[
    ("--config", Takes::Text),
    ("--keypair", Takes::Text),
    ("--send-rpc-url", Takes::Text),
    ("--send-api-key-file", Takes::Text),
];
const SWITCHES: &[&str] = &["--cancel-resting"];

/// The send endpoint's flags: the execution client's `send_rpc_url`
/// (`--send-rpc-url <url>`) and `send_api_key_path` (`--send-api-key-file
/// <path>`). An absent flag leaves the adapter's default.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SendArgs {
    pub rpc_url: Option<String>,
    pub api_key_path: Option<PathBuf>,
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
        ],
        "rebalance" => &[
            ("--config", true),
            ("--keypair", true),
            ("--send-rpc-url", false),
            ("--send-api-key-file", false),
        ],
        "cancel-all" => &[
            ("--keypair", true),
            ("--send-rpc-url", false),
            ("--send-api-key-file", false),
        ],
        other => unreachable!("{other}: not a subcommand CliArgs::parse admits"),
    };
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
        },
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

    /// The send endpoint's flags reach each command that sends; `dry-run`
    /// sends nothing and refuses them.
    #[test]
    fn the_send_endpoint_flags_reach_every_command_that_sends() {
        let send = [
            "--send-rpc-url",
            "https://send.example",
            "--send-api-key-file",
            "/k/send-key",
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
        for flag in ["--send-rpc-url", "--send-api-key-file"] {
            let e = line(&["dry-run", "--config", "c.toml", flag, "x"]).expect_err("refused");
            assert_eq!(e.to_string(), format!("dry-run does not take {flag}"));
        }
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
}
