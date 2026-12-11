//! A flag joined to its value (`--flag=value`) is refused by every bin
//! before it opens a connection or writes a file. Read as no flag at all,
//! the run went on with the flag's default: `drv-spot-order place --instr=1`
//! sent to instrument 0.
//!
//! So is a line without the bin's subcommand, one whose first word is not a
//! subcommand, and a value its flag does not take: `drv-probe --minutes 2`
//! ran `version`, and `drv-spot-order place --offset-pct NaN` priced an ask
//! at 0. The word that is not read is not echoed.
//!
//! Each bin runs against a loopback listener that counts the connections it
//! is offered, in a directory of its own. Every run names the listener for
//! both endpoints: a line read otherwise than the test expects does not
//! reach the default ones.

use std::io::Read as _;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use ed25519_dalek::SigningKey;

struct Bin {
    exe: &'static str,
    subcommand: Option<&'static str>,
    /// A command line that reaches the network or writes the bin's file.
    base: &'static [&'static str],
    /// Each flag of the bin that takes a value, joined to one it would take.
    joined: &'static [&'static str],
    /// The bin's flags that take no value.
    switches: &'static [&'static str],
    /// `(flag, a value it does not take, what the refusal says)`.
    bad: &'static [(&'static str, &'static str, &'static str)],
}

/// `{rpc}` and `{ws}` are the listener, `{dir}` the run's directory, `{key}`
/// a wallet keypair file.
const BINS: &[Bin] = &[
    Bin {
        exe: env!("CARGO_BIN_EXE_drv-capture"),
        subcommand: None,
        base: &["--rpc-url", "{rpc}", "--out-dir", "{dir}"],
        joined: &[
            "--account=spot-client-infos",
            "--instr=1",
            "--out-dir={dir}",
        ],
        switches: &[],
        bad: &[
            (
                "--account",
                "wallet",
                "--account needs one of instr|spot-client-infos",
            ),
            ("--instr", "x1", "--instr needs a whole number"),
            ("--out-dir", "", "--out-dir needs a value"),
        ],
    },
    Bin {
        exe: env!("CARGO_BIN_EXE_drv-exec-live"),
        subcommand: Some("ioc-fill"),
        base: &[
            "--keypair",
            "{key}",
            "--out",
            "{dir}/run.jsonl",
            "--rpc-url",
            "{rpc}",
        ],
        joined: &[
            "--keypair={key}",
            "--out={dir}/run.jsonl",
            "--qty=0.05",
            "--below-bps=500",
            "--wait-secs=60",
        ],
        switches: &[],
        bad: &[
            ("--qty", "NaN", "--qty needs a finite number"),
            ("--below-bps", "half", "--below-bps needs a whole number"),
            ("--wait-secs", "soon", "--wait-secs needs a whole number"),
        ],
    },
    Bin {
        exe: env!("CARGO_BIN_EXE_drv-probe"),
        subcommand: Some("soak"),
        base: &["--rpc-url", "{rpc}", "--ws-url", "{ws}"],
        joined: &["--minutes=1", "--instr=1"],
        switches: &[],
        bad: &[
            ("--minutes", "2.5", "--minutes needs a whole number"),
            ("--instr", "-1", "--instr needs a whole number"),
        ],
    },
    Bin {
        exe: env!("CARGO_BIN_EXE_drv-setup"),
        subcommand: Some("keygen"),
        base: &["--keypair", "{dir}/wallet.json"],
        joined: &["--keypair={dir}/wallet.json", "--usdc=5"],
        switches: &[],
        bad: &[("--usdc", "inf", "--usdc needs a finite number")],
    },
    Bin {
        exe: env!("CARGO_BIN_EXE_drv-spot-order"),
        subcommand: Some("place"),
        base: &[
            "--keypair",
            "{key}",
            "--side",
            "bid",
            "--qty",
            "0.02",
            "--rpc-url",
            "{rpc}",
        ],
        joined: &[
            "--keypair={key}",
            "--instr=1",
            "--side=ask",
            "--notional-usd=5",
            "--qty=0.02",
            "--offset-pct=-5",
            "--order-id=7",
        ],
        switches: &["--flatten", "--marketable", "--ioc", "--allow-large"],
        bad: &[
            ("--offset-pct", "NaN", "--offset-pct needs a finite number"),
            ("--qty", "inf", "--qty needs a finite number"),
            (
                "--notional-usd",
                "five",
                "--notional-usd needs a finite number",
            ),
            ("--side", "sideways", "--side needs one of bid|ask"),
            ("--order-id", "7.5", "--order-id needs an integer"),
            ("--instr", "one", "--instr needs a whole number"),
        ],
    },
    Bin {
        exe: env!("CARGO_BIN_EXE_drv-spot-order"),
        subcommand: Some("replace"),
        base: &[
            "--keypair",
            "{key}",
            "--old",
            "7",
            "--side",
            "bid",
            "--price",
            "50",
            "--qty",
            "0.02",
            "--rpc-url",
            "{rpc}",
        ],
        joined: &[
            "--keypair={key}",
            "--instr=1",
            "--old=7",
            "--side=ask",
            "--price=50",
            "--qty=0.02",
            "--old2=8",
            "--side2=ask",
            "--price2=60",
            "--qty2=0.02",
        ],
        switches: &["--post-only", "--marketable", "--allow-large"],
        bad: &[
            ("--old", "7.5", "--old needs an integer"),
            ("--price", "NaN", "--price needs a finite number"),
            ("--old2", "seven", "--old2 needs an integer"),
            ("--side2", "sideways", "--side2 needs one of bid|ask"),
            ("--price2", "inf", "--price2 needs a finite number"),
            ("--qty2", "lots", "--qty2 needs a finite number"),
        ],
    },
];

/// The endpoint flags, taken by every bin.
const ENDPOINT_JOINED: &[&str] = &[
    "--rpc-url={rpc}",
    "--ws-url={ws}",
    "--api-key-file={dir}/provider-key",
];

/// A loopback listener that closes every connection it is offered.
struct Listener {
    port: u16,
    offered: Arc<AtomicUsize>,
}

impl Listener {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let offered = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&offered);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if stream.is_ok() {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
            }
        });
        Self { port, offered }
    }

    /// Connections offered since `before`, this call's own excluded. The
    /// listener closes them in the order they came: when it closes this
    /// one, every earlier one is counted.
    fn offered_since(&self, before: usize) -> usize {
        let mut marker = TcpStream::connect(("127.0.0.1", self.port)).expect("marker");
        let _ = marker.read(&mut [0u8; 1]);
        self.offered.load(Ordering::SeqCst) - before - 1
    }
}

struct Outcome {
    refused: bool,
    stderr: String,
    connections: usize,
    files: usize,
}

/// Run `bin` with `args` in a new directory.
fn run(bin: &Bin, args: &[&str], listener: &Listener, key: &Path, n: usize) -> Outcome {
    run_as(bin, bin.subcommand, args, listener, key, n)
}

/// Run `bin` with `first` as its first argument, then `args`.
fn run_as(
    bin: &Bin,
    first: Option<&str>,
    args: &[&str],
    listener: &Listener,
    key: &Path,
    n: usize,
) -> Outcome {
    let dir = std::env::temp_dir().join(format!("{}-drv-flags-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("run dir");
    let fill = |arg: &str| {
        arg.replace("{rpc}", &format!("http://127.0.0.1:{}", listener.port))
            .replace("{ws}", &format!("ws://127.0.0.1:{}", listener.port))
            .replace("{dir}", &dir.display().to_string())
            .replace("{key}", &key.display().to_string())
    };
    let endpoints = [("--rpc-url", "{rpc}"), ("--ws-url", "{ws}")]
        .into_iter()
        .filter(|(flag, _)| !args.contains(flag))
        .flat_map(|(flag, url)| [flag.to_string(), fill(url)]);
    let before = listener.offered.load(Ordering::SeqCst);
    let output = Command::new(bin.exe)
        .args(first)
        .args(args.iter().map(|arg| fill(arg)))
        .args(endpoints)
        .env_remove("RUST_LOG")
        .output()
        .expect("the bin runs");
    let outcome = Outcome {
        refused: !output.status.success(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        connections: listener.offered_since(before),
        files: std::fs::read_dir(&dir).expect("run dir").count(),
    };
    let _ = std::fs::remove_dir_all(&dir);
    outcome
}

/// A wallet keypair file of the test named `test`.
fn wallet_keypair(test: &str) -> PathBuf {
    let key = SigningKey::from_bytes(&[7u8; 32]);
    let mut bytes = key.to_bytes().to_vec();
    bytes.extend_from_slice(&key.verifying_key().to_bytes());
    let path = std::env::temp_dir().join(format!(
        "{}-drv-flags-{test}-wallet.json",
        std::process::id()
    ));
    std::fs::write(&path, serde_json::to_string(&bytes).expect("json")).expect("keypair file");
    path
}

/// `base` without `flag` and its value.
fn without<'a>(base: &[&'a str], flag: &str) -> Vec<&'a str> {
    match base.iter().position(|arg| *arg == flag) {
        Some(at) => [&base[..at], &base[at + 2..]].concat(),
        None => base.to_vec(),
    }
}

#[test]
fn every_bin_refuses_a_flag_joined_to_a_value_before_it_connects_or_writes() {
    let listener = Listener::start();
    let key = wallet_keypair("joined");
    let mut n = 0;
    let mut failures = Vec::new();
    for bin in BINS {
        let name = Path::new(bin.exe)
            .file_name()
            .expect("bin name")
            .to_string_lossy();
        // The measure has a reading: the base command line connects or writes.
        n += 1;
        let base = run(bin, bin.base, &listener, &key, n);
        assert!(
            base.connections + base.files > 0,
            "{name}: the base command line neither connected nor wrote: {}",
            base.stderr
        );
        let value_flags = bin
            .joined
            .iter()
            .chain(ENDPOINT_JOINED)
            .map(|j| (*j, false));
        let switches = bin.switches.iter().map(|s| (*s, true));
        for (flag, is_switch) in value_flags.chain(switches) {
            let name_of = flag.split('=').next().expect("flag name");
            let (joined, says) = if is_switch {
                (format!("{flag}=1"), format!("{name_of} takes no value"))
            } else {
                (flag.to_string(), format!("{name_of}=<value> is not read"))
            };
            let mut args = without(bin.base, name_of);
            args.push(&joined);
            n += 1;
            let got = run(bin, &args, &listener, &key, n);
            if !(got.refused && got.stderr.contains(&says) && got.connections + got.files == 0) {
                failures.push(format!(
                    "{name} {joined}: refused={} connections={} files={} stderr={:?}",
                    got.refused,
                    got.connections,
                    got.files,
                    got.stderr.lines().last().unwrap_or_default()
                ));
            }
        }
    }
    let _ = std::fs::remove_file(&key);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn every_bin_refuses_a_line_it_does_not_take_before_it_connects_or_writes() {
    const WORD: &str = "sk-SECRET";
    let listener = Listener::start();
    let key = wallet_keypair("refused");
    let mut n = 1_000;
    let mut failures = Vec::new();
    for bin in BINS {
        let name = Path::new(bin.exe)
            .file_name()
            .expect("bin name")
            .to_string_lossy();
        let mut lines: Vec<(Option<&str>, Vec<&str>, &str)> = match bin.subcommand {
            Some(_) => vec![
                (None, bin.base.to_vec(), "a subcommand is required ("),
                (
                    Some(WORD),
                    bin.base.to_vec(),
                    "argument 1 is not a subcommand of this tool (",
                ),
            ],
            None => vec![(
                Some(WORD),
                bin.base.to_vec(),
                "argument 1 is neither the subcommand, a flag nor a flag's value",
            )],
        };
        for (flag, value, says) in bin.bad {
            let mut args = without(bin.base, flag);
            args.extend([*flag, *value]);
            lines.push((bin.subcommand, args, says));
        }
        for (first, args, says) in lines {
            n += 1;
            let got = run_as(bin, first, &args, &listener, &key, n);
            let last = args.last().copied().unwrap_or_default();
            let echoed = got.stderr.contains(WORD)
                || (args.len() > bin.base.len() && !last.is_empty() && {
                    // The refusal names the flag; the value follows nowhere.
                    got.stderr.replace(says, "").contains(last)
                });
            if !(got.refused
                && got.stderr.contains(says)
                && !echoed
                && got.connections + got.files == 0)
            {
                failures.push(format!(
                    "{name} {first:?} {args:?}: refused={} echoed={echoed} connections={} files={} stderr={:?}",
                    got.refused,
                    got.connections,
                    got.files,
                    got.stderr.lines().last().unwrap_or_default()
                ));
            }
        }
    }
    let _ = std::fs::remove_file(&key);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// `drv-spot-order place` and `cancel` refuse each flag of `replace` before
/// they connect or write: read as no flag of theirs, `place --price 80` was
/// sent at the price it derives from the book.
#[test]
fn place_and_cancel_refuse_the_flags_of_replace_before_they_connect_or_write() {
    const PLACE: Bin = Bin {
        exe: env!("CARGO_BIN_EXE_drv-spot-order"),
        subcommand: Some("place"),
        base: &[
            "--keypair",
            "{key}",
            "--side",
            "bid",
            "--qty",
            "0.02",
            "--rpc-url",
            "{rpc}",
        ],
        joined: &[],
        switches: &[],
        bad: &[],
    };
    const CANCEL: Bin = Bin {
        exe: env!("CARGO_BIN_EXE_drv-spot-order"),
        subcommand: Some("cancel"),
        base: &[
            "--keypair",
            "{key}",
            "--side",
            "bid",
            "--order-id",
            "7",
            "--rpc-url",
            "{rpc}",
        ],
        joined: &[],
        switches: &[],
        bad: &[],
    };
    let replace_only: [&[&str]; 7] = [
        &["--old", "7"],
        &["--price", "80"],
        &["--old2", "8"],
        &["--side2", "ask"],
        &["--price2", "60"],
        &["--qty2", "0.02"],
        &["--post-only"],
    ];
    let listener = Listener::start();
    let key = wallet_keypair("replace-only");
    let mut n = 2_000;
    let mut failures = Vec::new();
    for bin in [&PLACE, &CANCEL] {
        let command = bin.subcommand.expect("a subcommand");
        // The measure has a reading: the base command line connects.
        n += 1;
        let base = run(bin, bin.base, &listener, &key, n);
        assert!(
            base.connections > 0,
            "{command}: the base command line did not connect: {}",
            base.stderr
        );
        for flag in replace_only {
            let args = [bin.base, flag].concat();
            n += 1;
            let got = run(bin, &args, &listener, &key, n);
            let says = format!("{} belongs to replace", flag[0]);
            if !(got.refused && got.stderr.contains(&says) && got.connections + got.files == 0) {
                failures.push(format!(
                    "{command} {flag:?}: refused={} connections={} files={} stderr={:?}",
                    got.refused,
                    got.connections,
                    got.files,
                    got.stderr.lines().last().unwrap_or_default()
                ));
            }
        }
    }
    let _ = std::fs::remove_file(&key);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
