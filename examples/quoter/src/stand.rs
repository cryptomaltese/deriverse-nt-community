//! Where a side of a ladder stands: the centre its levels are counted from,
//! the fair price, or, when its `limit` is farther than its nearest level
//! there, the one that puts that level on the limit. One rule for both sides:
//! farther is lower for a bid, higher for an ask. README, "Ladder mode",
//! Limit.

use deriverse_nt::common::resting::{ask_on_step, bid_on_step, spot_price_step_raw};

use crate::config::Numbers;
use crate::ladder::{level_price, ASK, BID};

/// How much farther than the middle of the venue's touch a quote of a side
/// with a limit may be, bps of it: the venue refuses a list with an order
/// about 9.375% from its last trade.
pub const REACH_BPS: i64 = 800;

/// `price` on the venue's step at it, moved farther.
#[must_use]
pub fn on_step(side: u8, price: i64) -> i64 {
    if side == BID {
        bid_on_step(price)
    } else {
        ask_on_step(price)
    }
}

/// How much farther than `from` `price` is; under 0: nearer.
fn farther(side: u8, price: i64, from: i64) -> i128 {
    let up = i128::from(price) - i128::from(from);
    if side == BID {
        -up
    } else {
        up
    }
}

/// The centre a side's levels are counted from, the step they are counted
/// on, and whether its limit holds it there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stand {
    pub centre: i64,
    pub step: i64,
    pub at_limit: bool,
}

impl Stand {
    /// `side` with its nearest level `near` and its `limit`, the fair price
    /// at `centre`: at it, on the venue's step there, when that puts the
    /// nearest level at the limit or farther, or there is none; else, on the
    /// step at the limit's grid price, at the centre whose level `near` is
    /// that price.
    #[must_use]
    pub fn new(side: u8, centre: i64, near: u32, limit: Option<i64>) -> Self {
        let step = spot_price_step_raw(centre);
        let nearest = on_step(side, level_price(centre, side, near, step));
        let Some(limit) = limit.filter(|limit| farther(side, nearest, *limit) < 0) else {
            return Self {
                centre,
                step,
                at_limit: false,
            };
        };
        let held = on_step(side, limit);
        let step = spot_price_step_raw(held);
        // The other side's level of the same number, from the held price.
        let back = if side == BID { ASK } else { BID };
        Self {
            centre: level_price(held, back, near, step),
            step,
            at_limit: true,
        }
    }

    /// The grid steps, at `self`'s step, from `self` to `to`, up > 0: what
    /// `side`'s nearest level moves by.
    #[must_use]
    pub fn steps_to(&self, side: u8, to: &Self) -> i64 {
        let index = |centre: i64| level_price(centre, side, 0, self.step) / self.step;
        index(to.centre) - index(self.centre)
    }
}

/// Where each side of `numbers` stands, the bids then the asks, the fair
/// price at `centre`; none for a side of no quote.
#[must_use]
pub fn stands(centre: i64, numbers: &Numbers) -> [Option<Stand>; 2] {
    [(BID, numbers.bid), (ASK, numbers.ask)].map(|(side, s)| {
        let limit = numbers.limits[usize::from(side)];
        (s.count > 0).then(|| Stand::new(side, centre, s.near, limit))
    })
}

/// Whether `price` on `side` is more than [`REACH_BPS`] farther than the
/// middle of the venue's touch.
#[must_use]
pub fn out_of_reach(side: u8, price: i64, venue_bid: i64, venue_ask: i64) -> bool {
    let both = i128::from(venue_bid) + i128::from(venue_ask);
    let up = 2 * i128::from(price) - both;
    let away = if side == BID { -up } else { up };
    away * 10_000 > both * i128::from(REACH_BPS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::price::to_raw;

    const SIDES: [u8; 2] = [BID, ASK];

    #[test]
    fn a_side_stands_at_the_fair_price_or_at_its_limit_whichever_is_farther() {
        let c = to_raw(59.342);
        for side in SIDES {
            let free = Stand::new(side, c, 2, None);
            assert_eq!((free.centre, free.step), (c, 5_000_000));
            assert!(!free.at_limit);
            // The price of level 2 from a stand.
            let level_2 = |limit: f64| {
                let s = Stand::new(side, c, 2, Some(to_raw(limit)));
                (on_step(side, level_price(s.centre, side, 2, s.step)), s)
            };
            let (nearer, at, farther) = if side == BID {
                (59.36, 59.335, 59.331)
            } else {
                (59.33, 59.35, 59.353)
            };
            assert_eq!(level_2(nearer).1, free, "{side}");
            assert_eq!(level_2(at).1, free, "{side}");
            let (price, held) = level_2(farther);
            assert!(held.at_limit, "{side}");
            assert_eq!(price, to_raw(if side == BID { 59.33 } else { 59.355 }));
        }
    }

    #[test]
    fn a_side_held_at_its_limit_does_not_move_with_the_fair_price() {
        for (side, limit) in [(BID, 59.0), (ASK, 60.0)] {
            let stand = |c: f64| Stand::new(side, to_raw(c), 1, Some(to_raw(limit)));
            let first = stand(59.34);
            for c in [59.1, 59.342, 59.5, 59.9] {
                assert_eq!(stand(c), first, "{side} {c}");
                assert_eq!(first.steps_to(side, &stand(c)), 0, "{side} {c}");
            }
        }
        // Past the limit a side moves with it, by what its quote moves.
        let bid = |c: f64| Stand::new(BID, to_raw(c), 1, Some(to_raw(59.0)));
        let ask = |c: f64| Stand::new(ASK, to_raw(c), 1, Some(to_raw(60.0)));
        assert_eq!(bid(59.34).steps_to(BID, &bid(58.992)), -2);
        assert_eq!(ask(59.34).steps_to(ASK, &ask(60.008)), 2);
    }

    #[test]
    fn steps_are_counted_on_the_first_stand_s_step_as_its_quote_s() {
        let at = |centre: i64, step: i64| Stand {
            centre,
            step,
            at_limit: false,
        };
        // From a centre on a step: the ask's nearest quote moves with the
        // next step under it, the bid's with the next above.
        let on = at(50_000_000_000, 5_000_000);
        assert_eq!(on.steps_to(ASK, &at(49_999_000_000, 2_000_000)), -1);
        assert_eq!(on.steps_to(BID, &at(49_999_000_000, 2_000_000)), 0);
        assert_eq!(on.steps_to(ASK, &at(50_001_000_000, 5_000_000)), 0);
        assert_eq!(on.steps_to(BID, &at(50_001_000_000, 5_000_000)), 1);
        let fine = at(49_999_000_000, 2_000_000);
        assert_eq!(fine.steps_to(ASK, &at(50_003_000_000, 5_000_000)), 2);
        assert_eq!(fine.steps_to(BID, &at(50_003_000_000, 5_000_000)), 2);
    }

    #[test]
    fn a_price_is_out_of_reach_past_8_percent_of_the_middle_on_its_own_side() {
        let (b, a) = (to_raw(59.99), to_raw(60.01));
        for (side, last, past, nearer) in [(BID, 55.2, 55.199, 66.0), (ASK, 64.8, 64.801, 54.0)] {
            assert!(!out_of_reach(side, to_raw(last), b, a), "{side}");
            assert!(out_of_reach(side, to_raw(past), b, a), "{side}");
            assert!(!out_of_reach(side, to_raw(nearer), b, a), "{side}");
        }
    }
}
