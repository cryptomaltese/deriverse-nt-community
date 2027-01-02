//! `deriverse-quoter`: a two-sided post-only quoter on `WSOL-USDC.DERIVERSE`,
//! run inside a NautilusTrader `LiveNode` on the Deriverse adapter, around a
//! reference price from another venue. Its README is the spec.
//!
//! Two seams take private work without a change here: [`Reference`] (where
//! the reference price comes from) and [`QuoteGate`] (consulted before
//! quotes are placed). A binary hands both to [`run_cli`] in [`Seams`].

// Built at NautilusTrader's standard precision: a build that unifies
// `nautilus-model/high-precision` in (the Hyperliquid crate's default
// feature) fails here.
const _: () = assert!(
    nautilus_model::types::fixed::FIXED_PRECISION
        == nautilus_model::types::fixed::FIXED_PRECISION_STANDARD,
    "nautilus-model must build at standard precision"
);

// Every module is public: the tests and a binary of another crate read them.
pub mod cli;
pub mod config;
pub mod exit;
pub mod fair;
pub mod gate;
pub mod harness;
pub mod inventory;
pub mod keep;
pub mod ladder;
pub mod ladder_list;
pub mod ladder_mode;
pub mod ledger;
pub mod markout;
pub mod oneshot;
pub mod pause;
pub mod price;
pub mod quoter;
pub mod range;
pub mod rebalance;
pub mod reference;
pub mod requote;
pub mod run;
pub mod runlog;
pub mod side;
pub mod stand;
pub mod start;
pub mod steer;
pub mod stop_after;
pub mod stops;
pub mod tuning;

pub use gate::{Admit, AdmitAll, Proposal, QuoteGate};
pub use reference::{HyperliquidPerp, RefQuote, Reference};
pub use run::{run_cli, Seams};
