//! The two desired quote prices: fair value, half-spread and skew, on the
//! venue's price step (bids floor, asks ceil), clamped so neither crosses the
//! venue's touch. Prices are raw: USD × `DF`.

use deriverse_nt::common::consts::DF;
use deriverse_nt::common::resting::{
    ask_on_step, bid_on_step, instr0_min_qty_raw, spot_price_step_raw,
};

use crate::inventory::{order_sizes, Band};

/// The raw price of `px`, to the nearest raw unit.
#[must_use]
pub fn to_raw(px: f64) -> i64 {
    (px * DF as f64).round() as i64
}

/// `raw` in USD.
#[must_use]
pub fn from_raw(raw: i64) -> f64 {
    raw as f64 / DF as f64
}

/// The venue's price step at `raw`.
#[must_use]
pub fn step_at(raw: i64) -> i64 {
    spot_price_step_raw(raw)
}

/// s = k × clamp((inventory − target) / band, −1, 1), in bps; positive when
/// long. Quantities in the same unit.
#[must_use]
pub fn skew_bps(inventory: i64, target: i64, band: i64, k_bps: f64) -> f64 {
    let position = (inventory - target) as f64 / band as f64;
    k_bps * position.clamp(-1.0, 1.0)
}

/// A bid and an ask, raw.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quotes {
    pub bid: i64,
    pub ask: i64,
}

/// The desired quotes over fair value `f` (USD), half-spread `h_bps`, skew
/// `s_bps`, and the venue's touch `venue_bid` / `venue_ask` (raw):
/// bid = ⌊f × (1 − (h + s)/10⁴)⌋ on the step, ask = ⌈f × (1 + (h − s)/10⁴)⌉ on
/// the step; a bid at or above the venue's ask is lowered to the highest
/// step under it, an ask at or below the venue's bid raised to the lowest
/// step over it. `None` when the venue's book is locked or crossed, or the
/// result is not a positive bid under the ask.
#[must_use]
pub fn desired_quotes(
    f: f64,
    h_bps: f64,
    s_bps: f64,
    venue_bid: i64,
    venue_ask: i64,
) -> Option<Quotes> {
    if venue_bid >= venue_ask {
        return None;
    }
    let mut bid = bid_on_step(to_raw(f * (1.0 - (h_bps + s_bps) / 1e4)));
    let mut ask = ask_on_step(to_raw(f * (1.0 + (h_bps - s_bps) / 1e4)));
    if bid >= venue_ask {
        bid = bid_on_step(venue_ask - 1);
    }
    if ask <= venue_bid {
        ask = ask_on_step(venue_bid + 1);
    }
    (bid > 0 && bid < ask).then_some(Quotes { bid, ask })
}

/// What the two desired orders read. Prices raw, quantities nano-SOL.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct QuoteInput {
    /// Fair value, USD.
    pub f: f64,
    pub inventory: i64,
    pub band: Band,
    pub qty: i64,
    pub size_increment: i64,
    pub half_spread_bps: f64,
    pub skew_k_bps: f64,
    pub venue_bid: i64,
    pub venue_ask: i64,
    /// The strategy's own live orders (pending, resting, modifying or
    /// cancelling).
    pub own_bid: Option<i64>,
    pub own_ask: Option<i64>,
}

/// The two desired orders and the skew they were priced at.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Desired {
    pub skew_bps: f64,
    /// (price, size) of the bid and of the ask; `None`: no order there.
    pub bid: Option<(i64, i64)>,
    pub ask: Option<(i64, i64)>,
    /// Bid, ask: the side has a price and a size above 0 under the venue's
    /// minimum at that price, and so no order.
    pub under_minimum: [bool; 2],
}

/// The desired orders: the skew at the inventory, each side's size
/// (`order_sizes`), and the quotes (`desired_quotes`) against the touch with
/// the strategy's own live orders in it (they rest on the venue's book even
/// when the last venue quote predates them). A side has an order when its
/// size is at least the venue's minimum at its own price
/// (`instr0_min_qty_raw`).
#[must_use]
pub fn desired_orders(q: &QuoteInput) -> Desired {
    let skew = skew_bps(q.inventory, q.band.target, q.band.half_width, q.skew_k_bps);
    let (bid_qty, ask_qty) = order_sizes(q.inventory, q.band, q.qty, q.size_increment);
    let touch_bid = q.own_bid.map_or(q.venue_bid, |p| p.max(q.venue_bid));
    let touch_ask = q.own_ask.map_or(q.venue_ask, |p| p.min(q.venue_ask));
    let quotes = desired_quotes(q.f, q.half_spread_bps, skew, touch_bid, touch_ask);
    let order = |price: i64, n: i64| (n >= instr0_min_qty_raw(price)).then_some((price, n));
    let under = |price: i64, n: i64| n > 0 && n < instr0_min_qty_raw(price);
    Desired {
        skew_bps: skew,
        bid: quotes.and_then(|p| order(p.bid, bid_qty)),
        ask: quotes.and_then(|p| order(p.ask, ask_qty)),
        under_minimum: quotes.map_or([false; 2], |p| {
            [under(p.bid, bid_qty), under(p.ask, ask_qty)]
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 61.980 etc. as raw.
    fn px(s: &str) -> i64 {
        to_raw(s.parse::<f64>().expect("a price"))
    }

    #[test]
    fn an_ask_is_raised_to_its_step_and_a_price_on_the_step_stays() {
        // From 50 to 100 the step is 0.005; from 100 to 200 it is 0.01.
        assert_eq!(ask_on_step(px("62.0155")), px("62.020"));
        assert_eq!(ask_on_step(px("62.020")), px("62.020"));
        assert_eq!(ask_on_step(px("62.020000001")), px("62.025"));
        assert_eq!(ask_on_step(px("99.998")), px("100.000"));
        assert_eq!(ask_on_step(px("100.000000001")), px("100.010"));
        assert_eq!(step_at(px("62.0")), 5_000_000);
    }

    #[test]
    fn skew_is_k_times_the_clamped_position_in_the_band_positive_when_long() {
        // Target 1.1 SOL, band 0.5 SOL, k 1.5 bps, in nano-SOL.
        let (t, w, k) = (1_100_000_000, 500_000_000, 1.5);
        let s = |inv: i64| skew_bps(inv, t, w, k);
        assert!((s(1_100_000_000) - 0.0).abs() < 1e-12);
        assert!((s(1_600_000_000) - 1.5).abs() < 1e-12); // upper edge
        assert!((s(1_350_000_000) - 0.75).abs() < 1e-12);
        assert!((s(600_000_000) + 1.5).abs() < 1e-12); // lower edge
        assert!((s(2_000_000_000) - 1.5).abs() < 1e-12); // beyond: clamped
        assert!((s(0) + 1.5).abs() < 1e-12);
    }

    #[test]
    fn at_zero_skew_the_quotes_are_the_half_spread_around_fair_value_on_the_step() {
        // F 62.000, h 2.5: bid 61.9845 floors to 61.980, ask 62.0155 ceils
        // to 62.020.
        let q = desired_quotes(62.0, 2.5, 0.0, px("61.900"), px("62.100"));
        assert_eq!(
            q,
            Some(Quotes {
                bid: px("61.980"),
                ask: px("62.020")
            })
        );
    }

    #[test]
    fn a_long_inventory_lowers_both_quotes_and_a_short_one_raises_both() {
        // Upper edge, s = +1.5: bid 62 × (1 − 4/10⁴) = 61.9752 → 61.975;
        // ask 62 × (1 + 1/10⁴) = 62.0062 → 62.010.
        let long = desired_quotes(62.0, 2.5, 1.5, px("61.900"), px("62.100"));
        assert_eq!(
            long,
            Some(Quotes {
                bid: px("61.975"),
                ask: px("62.010")
            })
        );
        // Lower edge, s = −1.5: bid 62 × (1 − 1/10⁴) = 61.9938 → 61.990;
        // ask 62 × (1 + 4/10⁴) = 62.0248 → 62.025.
        let short = desired_quotes(62.0, 2.5, -1.5, px("61.900"), px("62.100"));
        assert_eq!(
            short,
            Some(Quotes {
                bid: px("61.990"),
                ask: px("62.025")
            })
        );
    }

    #[test]
    fn a_bid_at_or_over_the_venue_ask_drops_one_step_under_it() {
        // Desired bid 61.980 over a venue ask of 61.970: 61.965.
        let q = desired_quotes(62.0, 2.5, 0.0, px("61.950"), px("61.970"));
        assert_eq!(
            q,
            Some(Quotes {
                bid: px("61.965"),
                ask: px("62.020")
            })
        );
        // Equal to the venue ask counts as crossing.
        let q = desired_quotes(62.0, 2.5, 0.0, px("61.950"), px("61.980"));
        assert_eq!(q.map(|q| q.bid), Some(px("61.975")));
        // Across the 100 boundary the step under 100.010 is 0.01: 100.000.
        let q = desired_quotes(100.2, 2.5, 0.0, px("99.990"), px("100.010"));
        assert_eq!(q.map(|q| q.bid), Some(px("100.000")));
    }

    #[test]
    fn an_ask_at_or_under_the_venue_bid_rises_one_step_over_it() {
        // Desired ask 62.020 under a venue bid of 62.030: 62.035.
        let q = desired_quotes(62.0, 2.5, 0.0, px("62.030"), px("62.050"));
        assert_eq!(
            q,
            Some(Quotes {
                bid: px("61.980"),
                ask: px("62.035")
            })
        );
        let q = desired_quotes(62.0, 2.5, 0.0, px("62.020"), px("62.050"));
        assert_eq!(q.map(|q| q.ask), Some(px("62.025")));
    }

    #[test]
    fn near_100_each_side_takes_the_step_of_its_own_price() {
        // F 99.99: bid 99.9650025 → 99.965 (0.005); ask 100.0149975 → 100.02
        // (0.01).
        let q = desired_quotes(99.99, 2.5, 0.0, px("99.900"), px("100.100"));
        assert_eq!(
            q,
            Some(Quotes {
                bid: px("99.965"),
                ask: px("100.020")
            })
        );
    }

    const SOL: i64 = 1_000_000_000;

    /// F 62.00, target 1.1 ± 0.5 SOL, orders of 0.15, h 2.5, k 1.5, venue
    /// 61.900 / 62.100, no own order.
    fn input() -> QuoteInput {
        QuoteInput {
            f: 62.0,
            inventory: 1_100_000_000,
            band: Band {
                target: 1_100_000_000,
                half_width: 500_000_000,
            },
            qty: 150_000_000,
            size_increment: 1,
            half_spread_bps: 2.5,
            skew_k_bps: 1.5,
            venue_bid: px("61.900"),
            venue_ask: px("62.100"),
            own_bid: None,
            own_ask: None,
        }
    }

    #[test]
    fn at_target_both_orders_quote_the_quantity_at_the_half_spread() {
        let d = desired_orders(&input());
        assert!(d.skew_bps.abs() < 1e-12);
        assert_eq!(d.bid, Some((px("61.980"), 150_000_000)));
        assert_eq!(d.ask, Some((px("62.020"), 150_000_000)));
    }

    #[test]
    fn at_each_band_edge_the_side_toward_it_has_no_order() {
        // Upper edge 1.6 SOL: s = +1.5, no bid; the ask 62.0062 → 62.010.
        let upper = desired_orders(&QuoteInput {
            inventory: 16 * SOL / 10,
            ..input()
        });
        assert!((upper.skew_bps - 1.5).abs() < 1e-12);
        assert_eq!(upper.bid, None);
        assert_eq!(upper.ask, Some((px("62.010"), 150_000_000)));
        // Lower edge 0.6 SOL: s = −1.5, no ask; the bid 61.9938 → 61.990.
        let lower = desired_orders(&QuoteInput {
            inventory: 6 * SOL / 10,
            ..input()
        });
        assert!((lower.skew_bps + 1.5).abs() < 1e-12);
        assert_eq!(lower.bid, Some((px("61.990"), 150_000_000)));
        assert_eq!(lower.ask, None);
        // 0.1 SOL under the upper edge: a bid of 0.1.
        let near = desired_orders(&QuoteInput {
            inventory: 15 * SOL / 10,
            ..input()
        });
        assert_eq!(near.bid.map(|b| b.1), Some(100_000_000));
    }

    /// Each side's minimum is the venue's at that side's own price: 0.05 up
    /// to 50, 0.02 above. F 50.0025 at h 0.1: bid 50.0024999 → 50.000 (step
    /// 0.005), ask 50.0030000 → 50.005. F 49.901: bid 49.9005 → 49.900 (step
    /// 0.002), ask 49.9015 → 49.902.
    #[test]
    fn each_side_s_minimum_is_the_venue_s_at_its_own_price() {
        let at = |f: f64, qty: i64| {
            desired_orders(&QuoteInput {
                f,
                qty,
                half_spread_bps: 0.1,
                venue_bid: px("49.000"),
                venue_ask: px("51.000"),
                ..input()
            })
        };
        let two = 20_000_000;
        let five = 50_000_000;
        let d = at(50.0025, two);
        assert_eq!((d.bid, d.ask), (None, Some((px("50.005"), two))));
        assert_eq!(d.under_minimum, [true, false]);
        let d = at(50.0025, five);
        assert_eq!(
            (d.bid, d.ask),
            (Some((px("50.000"), five)), Some((px("50.005"), five)))
        );
        assert_eq!(d.under_minimum, [false, false]);
        let d = at(49.901, five);
        assert_eq!(
            (d.bid, d.ask),
            (Some((px("49.900"), five)), Some((px("49.902"), five)))
        );
        let d = at(49.901, two);
        assert_eq!((d.bid, d.ask), (None, None));
        assert_eq!(d.under_minimum, [true, true]);
    }

    /// A side at or beyond its band edge has a size of 0: no order, and not
    /// under the minimum; one with less room than the minimum is under it.
    #[test]
    fn a_side_with_no_room_is_not_under_the_minimum() {
        let upper = desired_orders(&QuoteInput {
            inventory: 16 * SOL / 10,
            ..input()
        });
        assert_eq!(upper.bid, None);
        assert_eq!(upper.under_minimum, [false, false]);
        // 0.01 left under the upper edge: under 0.02 at any bid above 50.
        let near = desired_orders(&QuoteInput {
            inventory: 159 * SOL / 100,
            ..input()
        });
        assert_eq!(near.bid, None);
        assert_eq!(near.under_minimum, [true, false]);
    }

    #[test]
    fn an_own_order_at_the_touch_clamps_the_other_side() {
        // F 61.95: ask 61.9654875 → 61.970, bid 61.9345125 → 61.930.
        let base = QuoteInput {
            f: 61.95,
            venue_bid: px("61.950"),
            venue_ask: px("62.050"),
            ..input()
        };
        let free = desired_orders(&base);
        assert_eq!(free.ask.map(|a| a.0), Some(px("61.970")));
        // The strategy's bid rests at 62.000, over the last venue bid: the
        // touch's bid is 62.000 and the ask goes one step over it.
        let own_bid = desired_orders(&QuoteInput {
            own_bid: Some(px("62.000")),
            ..base
        });
        assert_eq!(own_bid.ask.map(|a| a.0), Some(px("62.005")));
        assert_eq!(own_bid.bid.map(|b| b.0), Some(px("61.930")));
        // The strategy's ask rests at 61.900, under the last venue ask: the
        // bid goes one step under it.
        let own_ask = desired_orders(&QuoteInput {
            venue_bid: px("61.850"),
            venue_ask: px("62.000"),
            own_ask: Some(px("61.900")),
            ..base
        });
        assert_eq!(own_ask.bid.map(|b| b.0), Some(px("61.895")));
        assert_eq!(own_ask.ask.map(|a| a.0), Some(px("61.970")));
        // An own order behind the touch leaves it the venue's.
        let behind = desired_orders(&QuoteInput {
            own_bid: Some(px("61.900")),
            ..base
        });
        assert_eq!(behind.ask, free.ask);
    }

    #[test]
    fn a_locked_or_crossed_venue_book_gives_no_quotes() {
        assert_eq!(desired_quotes(62.0, 2.5, 0.0, px("62.0"), px("62.0")), None);
        assert_eq!(
            desired_quotes(62.0, 2.5, 0.0, px("62.01"), px("62.0")),
            None
        );
        // Fair value inside a one-step venue spread: both quotes sit outside
        // it, unclamped.
        let q = desired_quotes(62.0, 2.5, 0.0, px("61.995"), px("62.000"));
        assert_eq!(
            q,
            Some(Quotes {
                bid: px("61.980"),
                ask: px("62.020")
            })
        );
    }
}
