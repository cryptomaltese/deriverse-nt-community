//! Profit and loss since start: cash moved by fills and commissions, plus
//! the inventory change marked at fair value, less network fees; and its
//! split into spread captured at fill, markout and fees.
//!
//! pnl(F) = cash + (inv − inv₀) × F − fee_lamports × 10⁻⁹ × F, with
//! cash = Σ −σ·p·q − Σ commission (σ = +1 buy, −1 sell; a rebate is a
//! negative commission). Per fill, −σ·p·q + σ·q·F = σ·q·(F_fill − p) +
//! σ·q·(F − F_fill), so pnl = spread + markout − commission − network, with
//! spread = Σ σ·q·(F_fill − p) and markout = Σ σ·q·(F − F_fill).

use nautilus_model::enums::OrderSide;
use nautilus_model::events::OrderFilled;
use nautilus_model::types::Currency;

use crate::config::nano;

const NANO: f64 = 1e-9;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Side {
    Buy,
    Sell,
}

impl Side {
    /// σ: +1 for a buy, −1 for a sell.
    #[must_use]
    pub fn sign(self) -> f64 {
        match self {
            Self::Buy => 1.0,
            Self::Sell => -1.0,
        }
    }
}

/// One fill as the ledger books it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Entry {
    pub side: Side,
    /// nano-SOL.
    pub qty: i64,
    /// USD.
    pub px: f64,
    /// USD: positive paid, negative received (a maker rebate).
    pub commission_usd: f64,
}

/// The ledger entry of `fill`: its order's side, its quantity and price,
/// and its commission in USD: in the base currency `base` at `f` (else at
/// the fill's price), in any other currency as is. A maker rebate is a
/// negative commission.
#[must_use]
pub fn fill_entry(fill: &OrderFilled, base: Option<Currency>, f: Option<f64>) -> Entry {
    let side = if fill.order_side == OrderSide::Sell {
        Side::Sell
    } else {
        Side::Buy
    };
    let px = fill.last_px.as_f64();
    let commission_usd = match fill.commission {
        None => 0.0,
        Some(c) if base.is_some_and(|b| b == c.currency) => c.as_f64() * f.unwrap_or(px),
        Some(c) => c.as_f64(),
    };
    Entry {
        side,
        qty: nano(fill.last_qty.as_f64()),
        px,
        commission_usd,
    }
}

/// The run's fills, commissions and transactions.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Ledger {
    /// Inventory at start and now, nano-SOL.
    inv0: i64,
    inv: i64,
    /// USD.
    cash: f64,
    /// Σ commission, USD: positive paid, negative received.
    commission: f64,
    /// Σ of the negative commissions, as a positive USD amount.
    rebates: f64,
    /// Σ σ·q·F_fill and Σ σ·q·(F_fill − p), USD.
    signed_fair: f64,
    spread: f64,
    txs: u64,
    /// Lamports each transaction is charged.
    lamports_per_tx: u64,
    fills: [u64; 2],
    /// nano-SOL and USD, by side (buy, sell).
    volume: [i64; 2],
    notional: [f64; 2],
}

/// The split of a profit and loss, USD: `total = spread + markout −
/// commission − network`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Split {
    pub total: f64,
    pub spread: f64,
    pub markout: f64,
    pub commission: f64,
    pub rebates: f64,
    pub network: f64,
}

impl Ledger {
    /// A ledger starting at `inv0` nano-SOL, each transaction charged
    /// `lamports_per_tx`.
    #[must_use]
    pub fn new(inv0: i64, lamports_per_tx: u64) -> Self {
        Self {
            inv0,
            inv: inv0,
            lamports_per_tx,
            ..Self::default()
        }
    }

    /// One fill: `qty` nano-SOL at `px` USD, `commission` USD, with fair value
    /// `f_fill` when it filled.
    pub fn fill(&mut self, side: Side, qty: i64, px: f64, commission: f64, f_fill: f64) {
        let sign = side.sign();
        let q = qty as f64 * NANO;
        let i = usize::from(side == Side::Sell);
        self.inv += if side == Side::Buy { qty } else { -qty };
        self.cash += -sign * px * q - commission;
        self.commission += commission;
        if commission < 0.0 {
            self.rebates -= commission;
        }
        self.signed_fair += sign * q * f_fill;
        self.spread += sign * q * (f_fill - px);
        self.fills[i] += 1;
        self.volume[i] += qty;
        self.notional[i] += px * q;
    }

    /// `n` transactions the strategy caused.
    pub fn txs(&mut self, n: u64) {
        self.txs += n;
    }

    /// An order denied locally sent no transaction.
    pub fn untx(&mut self) {
        self.txs = self.txs.saturating_sub(1);
    }

    #[must_use]
    pub fn inventory(&self) -> i64 {
        self.inv
    }

    #[must_use]
    pub fn inventory0(&self) -> i64 {
        self.inv0
    }

    #[must_use]
    pub fn cash(&self) -> f64 {
        self.cash
    }

    #[must_use]
    pub fn tx_count(&self) -> u64 {
        self.txs
    }

    /// Fills, volume (nano-SOL) and notional (USD) of `side`.
    #[must_use]
    pub fn side_totals(&self, side: Side) -> (u64, i64, f64) {
        let i = usize::from(side == Side::Sell);
        (self.fills[i], self.volume[i], self.notional[i])
    }

    /// Network fees, USD at `f`.
    #[must_use]
    pub fn network_usd(&self, f: f64) -> f64 {
        (self.txs * self.lamports_per_tx) as f64 * NANO * f
    }

    /// Profit and loss at fair value `f`.
    #[must_use]
    pub fn pnl(&self, f: f64) -> f64 {
        self.cash + (self.inv - self.inv0) as f64 * NANO * f - self.network_usd(f)
    }

    /// The split of `pnl(f)`.
    #[must_use]
    pub fn split(&self, f: f64) -> Split {
        let markout = (self.inv - self.inv0) as f64 * NANO * f - self.signed_fair;
        Split {
            total: self.pnl(f),
            spread: self.spread,
            markout,
            commission: self.commission,
            rebates: self.rebates,
            network: self.network_usd(f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOL: i64 = 1_000_000_000;
    const Q: i64 = 150_000_000; // 0.15

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-9
    }

    #[test]
    fn a_round_trip_at_fair_value_keeps_the_spread_and_the_rebates_less_the_network() {
        // Start 1 SOL; buy 0.15 at 61.98 and sell 0.15 at 62.02, F 62.00 at
        // both fills, each with a 0.0006 rebate; four transactions; F 62.10
        // at the end.
        let mut l = Ledger::new(SOL, 5_400);
        l.fill(Side::Buy, Q, 61.98, -0.0006, 62.00);
        l.fill(Side::Sell, Q, 62.02, -0.0006, 62.00);
        l.txs(4);
        assert_eq!(l.inventory(), SOL);
        // cash = −9.297 + 9.303 + 0.0012 = 0.0072
        assert!(close(l.cash(), 0.0072));
        // network = 21 600 lamports × 62.10 = 0.00134136
        assert!(close(l.network_usd(62.10), 0.001_341_36));
        assert!(close(l.pnl(62.10), 0.005_858_64));
        let s = l.split(62.10);
        assert!(close(s.spread, 0.006)); // 0.15 × 0.02 twice
        assert!(close(s.markout, 0.0)); // +0.015 − 0.015
        assert!(close(s.commission, -0.0012));
        assert!(close(s.rebates, 0.0012));
        assert!(close(s.network, 0.001_341_36));
        assert!(close(
            s.total,
            s.spread + s.markout - s.commission - s.network
        ));
        assert!(close(s.total, l.pnl(62.10)));
        let (fills, volume, notional) = l.side_totals(Side::Buy);
        assert_eq!((fills, volume), (1, Q));
        assert!(close(notional, 9.297));
        assert_eq!(l.side_totals(Side::Sell).0, 1);
    }

    #[test]
    fn a_buy_into_a_falling_market_shows_as_negative_markout() {
        // Buy 0.15 at 61.98 with F 62.00, paying 0.0001; one transaction;
        // F falls to 61.90.
        let mut l = Ledger::new(SOL, 5_400);
        l.fill(Side::Buy, Q, 61.98, 0.0001, 62.00);
        l.txs(1);
        assert_eq!(l.inventory(), SOL + Q);
        // pnl = −9.2971 + 0.15 × 61.90 − 5 400e-9 × 61.90
        assert!(close(l.pnl(61.90), -0.012_434_26));
        assert!(close(l.network_usd(61.90), 5_400e-9 * 61.90));
        // The same transaction charged 5 040 lamports.
        let mut cheaper = Ledger::new(SOL, 5_040);
        cheaper.fill(Side::Buy, Q, 61.98, 0.0001, 62.00);
        cheaper.txs(1);
        assert!(close(cheaper.network_usd(61.90), 5_040e-9 * 61.90));
        assert!(close(cheaper.pnl(61.90) - l.pnl(61.90), 360e-9 * 61.90));
        let s = l.split(61.90);
        assert!(close(s.spread, 0.003));
        assert!(close(s.markout, -0.015));
        assert!(close(s.commission, 0.0001));
        assert!(close(s.rebates, 0.0));
        assert!(close(s.total, -0.012_434_26));
    }

    use nautilus_core::{UnixNanos, UUID4};
    use nautilus_model::enums::{CurrencyType, LiquiditySide, OrderType};
    use nautilus_model::identifiers::{
        AccountId, ClientOrderId, InstrumentId, StrategyId, TradeId, TraderId, VenueOrderId,
    };
    use nautilus_model::types::{Money, Price, Quantity};

    fn wsol() -> Currency {
        Currency::new("WSOL", 9, 0, "WSOL", CurrencyType::Crypto)
    }

    fn filled(side: OrderSide, qty: &str, px: &str, commission: Option<Money>) -> OrderFilled {
        OrderFilled::new(
            TraderId::from("DRV-QUOTER-001"),
            StrategyId::from("QUOTER-001"),
            InstrumentId::from("WSOL-USDC.DERIVERSE"),
            ClientOrderId::from("O-1"),
            VenueOrderId::from("0-700"),
            AccountId::from("DERIVERSE-001"),
            TradeId::from("T-1"),
            side,
            OrderType::Limit,
            Quantity::from(qty),
            Price::from(px),
            Currency::USDC(),
            LiquiditySide::Maker,
            UUID4::new(),
            UnixNanos::from(1),
            UnixNanos::from(1),
            false,
            None,
            commission,
            None,
        )
    }

    #[test]
    fn a_fill_books_its_side_quantity_price_and_commission_in_usd() {
        // A maker buy of 0.15 at 61.98 with a 0.0006 USDC rebate (the
        // adapter's negative commission).
        let rebate = filled(
            OrderSide::Buy,
            "0.150000000",
            "61.980000000",
            Some(Money::new(-0.0006, Currency::USDC())),
        );
        let e = fill_entry(&rebate, Some(wsol()), Some(62.0));
        assert_eq!(e.side, Side::Buy);
        assert_eq!(e.qty, Q);
        assert!(close(e.px, 61.98));
        assert!(close(e.commission_usd, -0.0006));
        // A sell of 0.02 at 62.02 paying 0.00001 WSOL: at F 62.00, 0.00062.
        let base_fee = filled(
            OrderSide::Sell,
            "0.020000000",
            "62.020000000",
            Some(Money::new(0.00001, wsol())),
        );
        let e = fill_entry(&base_fee, Some(wsol()), Some(62.0));
        assert_eq!((e.side, e.qty), (Side::Sell, 20_000_000));
        assert!(close(e.commission_usd, 0.00062));
        // No F yet: at the fill's price, 0.0006202.
        let e = fill_entry(&base_fee, Some(wsol()), None);
        assert!(close(e.commission_usd, 0.000_620_2));
        // No commission: 0.
        let none = filled(OrderSide::Buy, "0.150000000", "61.980000000", None);
        assert!(close(
            fill_entry(&none, Some(wsol()), Some(62.0)).commission_usd,
            0.0
        ));
    }

    #[test]
    fn a_maker_rebate_raises_profit_by_its_amount() {
        // The same buy at 61.98 with F 62.00 at the fill and at the end:
        // 0.003 of spread, plus the 0.0006 rebate when there is one.
        let book = |commission: Option<Money>| {
            let fill = filled(OrderSide::Buy, "0.150000000", "61.980000000", commission);
            let e = fill_entry(&fill, Some(wsol()), Some(62.0));
            let mut l = Ledger::new(SOL, 5_400);
            l.fill(e.side, e.qty, e.px, e.commission_usd, 62.0);
            l
        };
        let plain = book(None);
        let rebated = book(Some(Money::new(-0.0006, Currency::USDC())));
        assert!(close(plain.pnl(62.0), 0.003));
        assert!(close(rebated.pnl(62.0), 0.0036));
        assert!(close(rebated.split(62.0).rebates, 0.0006));
        assert!(close(rebated.cash(), -9.2964));
    }

    #[test]
    fn a_sell_lowers_inventory_and_a_denied_order_takes_back_its_transaction() {
        let mut l = Ledger::new(SOL, 5_400);
        l.fill(Side::Sell, Q, 62.02, 0.0, 62.00);
        assert_eq!(l.inventory(), SOL - Q);
        assert_eq!(l.inventory0(), SOL);
        l.txs(2);
        l.untx();
        assert_eq!(l.tx_count(), 1);
        // Holding less SOL, a rise in F is a loss: −0.15 × (62.10 − 62.00).
        assert!(close(l.split(62.10).markout, -0.015));
    }
}
