//! `deriverse-quoter`: a two-sided post-only quoter on `WSOL-USDC.DERIVERSE`,
//! run inside a NautilusTrader `LiveNode` on the Deriverse adapter, around a
//! reference price from another venue. Its README is the spec.
//!
//! Two seams take private work without a change here: [`Reference`] (where
//! the reference price comes from) and [`QuoteGate`] (consulted before
//! quotes are placed). A binary hands both to [`run_cli`] in [`Seams`].

// CHECK(build): clippy's assertions_on_constants on a const-context assert.
// Built at NautilusTrader's standard precision: a build that unifies
// `nautilus-model/high-precision` in (the Hyperliquid crate's default
// feature) fails here.
const _: () = assert!(
    nautilus_model::types::fixed::FIXED_PRECISION
        == nautilus_model::types::fixed::FIXED_PRECISION_STANDARD,
    "nautilus-model must build at standard precision"
);

// CHECK(build): every module is public (the tests and a private binary read
// them); clippy's lints on public items (new_without_default and kin) apply.
pub mod cli;
pub mod config;
pub mod exit;
pub mod fair;
pub mod gate;
pub mod harness;
pub mod inventory;
pub mod ledger;
pub mod markout;
pub mod oneshot;
pub mod pause;
pub mod price;
pub mod quoter;
pub mod rebalance;
pub mod reference;
pub mod requote;
pub mod run;
pub mod runlog;
pub mod side;
pub mod start;
pub mod stops;
pub mod tuning;

pub use gate::{Admit, AdmitAll, Proposal, QuoteGate};
pub use reference::{HyperliquidPerp, RefQuote, Reference};
pub use run::{run_cli, Seams};
