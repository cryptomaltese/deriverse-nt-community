//! The reference price R: where it comes from ([`Reference`]), one sample of
//! it ([`RefQuote`]), and the default source ([`HyperliquidPerp`]): the SOL
//! perpetual's quotes from NautilusTrader's Hyperliquid data client, in the
//! same node.

use nautilus_hyperliquid::{HyperliquidDataClientConfig, HyperliquidDataClientFactory};
use nautilus_live::node::LiveNodeBuilder;
use nautilus_model::data::QuoteTick;
use nautilus_model::identifiers::{ClientId, InstrumentId};

/// The default reference: the SOL perpetual on Hyperliquid.
pub const REFERENCE_INSTRUMENT: &str = "SOL-USD-PERP.HYPERLIQUID";
/// The Hyperliquid data client's id in the node: its factory's name.
pub const HYPERLIQUID_CLIENT: &str = "HYPERLIQUID";
/// The environment variable NautilusTrader's Hyperliquid data client reads a
/// mainnet private key from when it is set. [`HyperliquidPerp`] refuses to
/// add its client while it is.
pub const HYPERLIQUID_KEY_VAR: &str = "HYPERLIQUID_PK";

/// One reference sample: best bid and ask, USD; the time the sample was
/// received and the source's own time of it, both UNIX ns.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RefQuote {
    pub bid: f64,
    pub ask: f64,
    pub recv_ns: u64,
    pub ts_ns: u64,
}

impl RefQuote {
    #[must_use]
    pub fn mid(&self) -> f64 {
        (self.bid + self.ask) / 2.0
    }

    /// Age at `now_ns`, s, from the older of the two times.
    #[must_use]
    pub fn age_s(&self, now_ns: u64) -> f64 {
        now_ns.saturating_sub(self.at_ns()) as f64 / 1e9
    }

    /// The sample's time: the earlier of its receive time and its source's
    /// time, so that a source's clock ahead of ours counts for nothing.
    #[must_use]
    pub fn at_ns(&self) -> u64 {
        self.recv_ns.min(self.ts_ns)
    }
}

/// Where R comes from. The strategy reads R only through
/// [`Reference::latest`], at each decision.
pub trait Reference {
    /// The data clients the source needs in the node, added to `builder`
    /// (`dry-run` and `run` only). Default: none.
    fn add_clients(&self, builder: LiveNodeBuilder) -> anyhow::Result<LiveNodeBuilder> {
        Ok(builder)
    }

    /// The quote subscriptions the strategy makes when it starts, after its
    /// own instrument's: `(instrument, client)`. Default: none.
    fn quote_subscriptions(&self) -> Vec<(InstrumentId, Option<ClientId>)> {
        Vec::new()
    }

    /// Each quote the strategy receives that is not of its own instrument.
    /// Default: ignored.
    fn on_quote(&mut self, _quote: &QuoteTick) {}

    /// The latest sample; none before the first.
    fn latest(&self) -> Option<RefQuote>;

    /// What the run's start line and summary name the reference.
    fn name(&self) -> String;
}

/// The sample `quote` gives when it is of `instrument_id`, both prices
/// finite and positive and the bid not above the ask: received at its
/// `ts_init` (the data client's receive time), of its `ts_event` (the
/// venue's time).
#[must_use]
pub fn reference_of(quote: &QuoteTick, instrument_id: InstrumentId) -> Option<RefQuote> {
    if quote.instrument_id != instrument_id {
        return None;
    }
    let (bid, ask) = (quote.bid_price.as_f64(), quote.ask_price.as_f64());
    let sane = |p: f64| p.is_finite() && p > 0.0;
    (sane(bid) && sane(ask) && bid <= ask).then_some(RefQuote {
        bid,
        ask,
        recv_ns: quote.ts_init.as_u64(),
        ts_ns: quote.ts_event.as_u64(),
    })
}

/// The default reference: the quotes of [`REFERENCE_INSTRUMENT`] from
/// NautilusTrader's Hyperliquid data client (public data, no key), which
/// this source adds to the node.
#[derive(Debug)]
pub struct HyperliquidPerp {
    instrument_id: InstrumentId,
    last: Option<RefQuote>,
}

impl HyperliquidPerp {
    /// The SOL perpetual, no sample yet.
    #[must_use]
    pub fn sol() -> Self {
        Self {
            instrument_id: InstrumentId::from(REFERENCE_INSTRUMENT),
            last: None,
        }
    }
}

/// Refuses a Hyperliquid private key in the environment (`set`): the data
/// client would build a signer from it, and the quoter signs nothing on
/// Hyperliquid.
fn refuse_key(set: bool) -> anyhow::Result<()> {
    anyhow::ensure!(
        !set,
        "{HYPERLIQUID_KEY_VAR} is set: unset it. drv-quoter reads Hyperliquid's public quotes \
         and takes no Hyperliquid key"
    );
    Ok(())
}

impl Reference for HyperliquidPerp {
    fn add_clients(&self, builder: LiveNodeBuilder) -> anyhow::Result<LiveNodeBuilder> {
        refuse_key(std::env::var_os(HYPERLIQUID_KEY_VAR).is_some())?;
        builder.add_data_client(
            None,
            Box::new(HyperliquidDataClientFactory::new()),
            Box::new(HyperliquidDataClientConfig::default()),
        )
    }

    fn quote_subscriptions(&self) -> Vec<(InstrumentId, Option<ClientId>)> {
        vec![(self.instrument_id, Some(ClientId::from(HYPERLIQUID_CLIENT)))]
    }

    fn on_quote(&mut self, quote: &QuoteTick) {
        if let Some(r) = reference_of(quote, self.instrument_id) {
            self.last = Some(r);
        }
    }

    fn latest(&self) -> Option<RefQuote> {
        self.last
    }

    fn name(&self) -> String {
        self.instrument_id.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_core::UnixNanos;
    use nautilus_model::types::{Price, Quantity};

    fn tick(instrument: &str, bid: &str, ask: &str, ts_event: u64, ts_init: u64) -> QuoteTick {
        QuoteTick::new(
            InstrumentId::from(instrument),
            Price::from(bid),
            Price::from(ask),
            Quantity::from("10.00"),
            Quantity::from("12.00"),
            UnixNanos::from(ts_event),
            UnixNanos::from(ts_init),
        )
    }

    #[test]
    fn the_reference_is_the_sol_perpetual_s_quote_and_no_other_instrument() {
        let mut r = HyperliquidPerp::sol();
        assert_eq!(r.latest(), None);
        r.on_quote(&tick("ETH-USD-PERP.HYPERLIQUID", "3000.1", "3000.2", 1, 2));
        r.on_quote(&tick("WSOL-USDC.DERIVERSE", "61.94", "61.96", 1, 2));
        assert_eq!(r.latest(), None);
        r.on_quote(&tick(REFERENCE_INSTRUMENT, "61.94", "61.96", 7, 9));
        let got = r.latest().expect("a sample");
        assert_eq!((got.bid, got.ask), (61.94, 61.96));
        // Received at the data client's receive time, of the venue's time.
        assert_eq!((got.recv_ns, got.ts_ns), (9, 7));
        assert!((got.mid() - 61.95).abs() < 1e-12);
        assert_eq!(r.name(), REFERENCE_INSTRUMENT);
    }

    #[test]
    fn a_quote_that_is_not_positive_or_is_crossed_is_no_reference_and_keeps_the_last() {
        let id = InstrumentId::from(REFERENCE_INSTRUMENT);
        for (bid, ask) in [
            ("0.00", "61.96"),
            ("61.94", "0.00"),
            ("-1.00", "61.96"),
            ("61.97", "61.96"),
        ] {
            assert_eq!(
                reference_of(&tick(REFERENCE_INSTRUMENT, bid, ask, 1, 2), id),
                None
            );
        }
        // A locked book (bid = ask) is a reference.
        assert!(reference_of(&tick(REFERENCE_INSTRUMENT, "61.95", "61.95", 1, 2), id).is_some());
        let mut r = HyperliquidPerp::sol();
        r.on_quote(&tick(REFERENCE_INSTRUMENT, "61.94", "61.96", 1, 2));
        r.on_quote(&tick(REFERENCE_INSTRUMENT, "61.97", "61.96", 3, 4));
        assert_eq!(r.latest().map(|q| q.ts_ns), Some(1));
    }

    #[test]
    fn age_counts_from_the_older_of_receive_and_event_time() {
        let q = RefQuote {
            bid: 61.94,
            ask: 61.96,
            recv_ns: 10_000_000_000,
            ts_ns: 9_000_000_000,
        };
        assert!((q.mid() - 61.95).abs() < 1e-12);
        assert!((q.age_s(12_000_000_000) - 3.0).abs() < 1e-12);
        assert_eq!(q.age_s(1), 0.0);
        // The venue's time ahead of the receive (clock offset): from the
        // receive.
        let ahead = RefQuote {
            ts_ns: 11_000_000_000,
            ..q
        };
        assert!((ahead.age_s(12_000_000_000) - 2.0).abs() < 1e-12);
    }

    #[test]
    fn the_default_subscribes_the_sol_perpetual_on_the_hyperliquid_client() {
        assert_eq!(
            HyperliquidPerp::sol().quote_subscriptions(),
            vec![(
                InstrumentId::from(REFERENCE_INSTRUMENT),
                Some(ClientId::from(HYPERLIQUID_CLIENT))
            )]
        );
    }

    #[test]
    fn a_key_is_refused_by_its_variable_s_name_and_no_key_is_admitted() {
        assert!(refuse_key(false).is_ok());
        let msg = format!("{:#}", refuse_key(true).expect_err("refused"));
        assert!(msg.contains("HYPERLIQUID_PK"), "{msg}");
    }
}
