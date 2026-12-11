//! `drv-quoter`: the quoter with its default seams, the SOL perpetual's
//! quotes from NautilusTrader's Hyperliquid data client and a gate that
//! admits both sides.

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().collect();
    deriverse_quoter::run_cli(&argv, deriverse_quoter::Seams::default()).await
}
