//! `drv-quoter` as a process: what its command line refuses before a node is
//! built. Nothing here reaches a network.

use std::process::Command;

/// A made-up private key: 32 bytes of hex, ending in a distinctive tail.
const KEY: &str = "0x00000000000000000000000000000000000000000000000000000000c0ffee11";

/// Runs `drv-quoter` with `args` in an empty directory, a Hyperliquid key in
/// its environment; its exit status and its stdout and stderr as one text.
fn with_key(label: &str, args: &[&str]) -> (bool, String) {
    let dir = std::env::temp_dir().join(format!(
        "drv-quoter-cli-test-{}-{label}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).expect("the test directory");
    let out = Command::new(env!("CARGO_BIN_EXE_drv-quoter"))
        .args(args)
        .env("HYPERLIQUID_PK", KEY)
        .current_dir(&dir)
        .output()
        .expect("drv-quoter ran");
    let _ = std::fs::remove_dir_all(&dir);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    (out.status.success(), text)
}

/// With `HYPERLIQUID_PK` set, the two commands that add the Hyperliquid data
/// client end in error at the node's build, naming the variable and never its
/// value; `run` ends so before its keypair file is read (the path given does
/// not exist).
#[test]
fn dry_run_and_run_end_in_error_at_the_node_s_build_while_a_hyperliquid_key_is_set() {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/config/example.toml");
    let cases: [(&str, &[&str]); 2] = [
        ("dry-run", &["dry-run", "--config", config]),
        (
            "run",
            &[
                "run",
                "--config",
                config,
                "--keypair",
                "/nonexistent/drv-quoter-cli-test.json",
            ],
        ),
    ];
    for (label, args) in cases {
        let (ok, text) = with_key(label, args);
        assert!(!ok, "{label}: {text}");
        assert!(
            text.contains("the node was not built: HYPERLIQUID_PK is set"),
            "{label}: {text}"
        );
        assert!(text.contains("QUOTER error"), "{label}: {text}");
        assert!(!text.contains("c0ffee11"), "{label}: {text}");
    }
}
