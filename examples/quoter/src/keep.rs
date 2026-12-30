//! A list that keeps the resting orders that are already right: which stay,
//! which come off, what is placed. README, "Ladder mode", Orders that stay.

use deriverse_nt::common::resting::instr0_min_qty_raw;
use nautilus_model::identifiers::ClientOrderId;

use crate::ladder::{Quote, Venue};

/// The most orders one list may leave on the book.
const RESTING_MAX: usize = 32;

/// An order that rests: its side, its price, its quantity left (nano-SOL).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rests {
    pub id: ClientOrderId,
    pub side: u8,
    pub price: i64,
    pub left: i64,
}

/// What a list does to one side: the orders that stay, the quotes added
/// behind one that stays, the quotes placed where none stays, the orders that
/// come off.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub stayed: usize,
    pub filled_up: usize,
    pub new: usize,
    pub canceled: usize,
}

impl Counts {
    /// The quotes the list places on the side.
    #[must_use]
    pub fn placed(&self) -> usize {
        self.filled_up + self.new
    }
}

/// A list that keeps an order: the quotes it places, the orders it takes off,
/// what rests at each price of the drawing once it lands, in the drawing's
/// order, and each side's counts, the bids' then the asks'.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Partial {
    pub place: Vec<Quote>,
    pub take_off: Vec<ClientOrderId>,
    pub after: Vec<Quote>,
    pub counts: [Counts; 2],
}

/// The counts of a list that replaces every order of `resting` by `quotes`.
#[must_use]
pub fn whole(quotes: &[Quote], resting: &[Rests]) -> [Counts; 2] {
    let mut counts = [Counts::default(); 2];
    for q in quotes {
        counts[usize::from(q.side)].new += 1;
    }
    for r in resting {
        counts[usize::from(r.side)].canceled += 1;
    }
    counts
}

/// The list that makes `resting` the drawing's `quotes` and keeps what is
/// right. At each quote's price: orders of no more than its size stay, and
/// what is missing is added when it is no less than `venue`'s minimum; orders
/// of more come off and the quote is placed. An order at no quote's price
/// comes off. `None` when no order stays, when a side takes off more orders
/// than it places, or when more than [`RESTING_MAX`] would rest.
#[must_use]
pub fn partial(quotes: &[Quote], resting: &[Rests], venue: &Venue) -> Option<Partial> {
    let mut p = Partial::default();
    let mut stays = vec![false; resting.len()];
    for q in quotes {
        let at = |r: &Rests| r.side == q.side && r.price == q.price;
        let orders = resting.iter().filter(|r| at(r)).count();
        let left: i64 = resting.iter().filter(|r| at(r)).map(|r| r.left).sum();
        let counts = &mut p.counts[usize::from(q.side)];
        if orders == 0 || left > q.size {
            counts.new += 1;
            p.place.push(*q);
            p.after.push(*q);
            continue;
        }
        for (stay, r) in stays.iter_mut().zip(resting) {
            *stay |= at(r);
        }
        counts.stayed += orders;
        let missing = (q.size - left) / venue.size_step * venue.size_step;
        let added = if missing >= venue.min_size.max(instr0_min_qty_raw(q.price)) {
            counts.filled_up += 1;
            p.place.push(Quote {
                size: missing,
                ..*q
            });
            missing
        } else {
            0
        };
        p.after.push(Quote {
            size: left + added,
            ..*q
        });
    }
    for (r, _) in resting.iter().zip(&stays).filter(|(_, stay)| !**stay) {
        p.counts[usize::from(r.side)].canceled += 1;
        p.take_off.push(r.id);
    }
    let stayed: usize = p.counts.iter().map(|c| c.stayed).sum();
    let fits = p.counts.iter().all(|c| c.canceled <= c.placed());
    (stayed > 0 && fits && stayed + p.place.len() <= RESTING_MAX).then_some(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ladder::{ASK, BID};
    use crate::ladder_mode::ladder_venue;

    /// 0.03 SOL.
    const SIZE: i64 = 30_000_000;

    /// `p` in cents of a USDC, raw.
    fn cents(p: i64) -> i64 {
        p * 10_000_000
    }

    fn quote(side: u8, p: i64, size: i64) -> Quote {
        Quote {
            side,
            price: cents(p),
            size,
        }
    }

    fn rests(id: &str, side: u8, p: i64, left: i64) -> Rests {
        Rests {
            id: ClientOrderId::from(id),
            side,
            price: cents(p),
            left,
        }
    }

    fn keep(quotes: &[Quote], resting: &[Rests]) -> Option<Partial> {
        partial(quotes, resting, &ladder_venue(cents(6_000)))
    }

    fn ids(ids: &[&str]) -> Vec<ClientOrderId> {
        ids.iter().map(|i| ClientOrderId::from(*i)).collect()
    }

    fn counts(stayed: usize, filled_up: usize, new: usize, canceled: usize) -> Counts {
        Counts {
            stayed,
            filled_up,
            new,
            canceled,
        }
    }

    #[test]
    fn each_price_is_left_added_to_replaced_or_placed_by_what_rests_there() {
        let quotes = [
            quote(BID, 5_999, SIZE),
            quote(BID, 5_998, SIZE),
            quote(ASK, 6_001, 2 * SIZE),
            quote(ASK, 6_002, SIZE),
        ];
        let resting = [
            // As much as wanted: it stays.
            rests("AS", BID, 5_999, SIZE),
            // More than wanted: it comes off, one of the right size goes on.
            rests("MORE", BID, 5_998, SIZE + 1_000),
            // Less than wanted: it stays, what is missing goes behind it.
            rests("LESS", ASK, 6_001, SIZE),
            // Nothing at 60.02: the quote goes on. At no quote's price: off.
            rests("ELSEWHERE", ASK, 6_003, SIZE),
        ];
        assert_eq!(
            keep(&quotes, &resting),
            Some(Partial {
                place: vec![quotes[1], quote(ASK, 6_001, SIZE), quotes[3]],
                take_off: ids(&["MORE", "ELSEWHERE"]),
                after: quotes.to_vec(),
                counts: [counts(1, 0, 1, 1), counts(1, 1, 1, 1)],
            })
        );
        assert_eq!(
            whole(&quotes, &resting),
            [counts(0, 0, 2, 2), counts(0, 0, 2, 2)]
        );
    }

    #[test]
    fn a_ladder_already_right_places_nothing_and_takes_nothing_off() {
        let quotes = [quote(BID, 5_999, SIZE), quote(ASK, 6_001, SIZE)];
        let resting = [rests("B", BID, 5_999, SIZE), rests("A", ASK, 6_001, SIZE)];
        let p = keep(&quotes, &resting).expect("both stay");
        assert_eq!((p.place.len(), p.take_off.len()), (0, 0));
        assert_eq!(p.after, quotes);
        assert_eq!(p.counts, [counts(1, 0, 0, 0); 2]);
    }

    #[test]
    fn what_is_missing_is_added_from_the_minimum_order_on() {
        // The minimum is 0.02 SOL above 50 USDC, 0.05 at 50 or less.
        for (price, missing, added) in [
            (6_001, 19_999_000, 0),
            (6_001, 20_000_000, 20_000_000),
            // Floored to 0.000001 SOL.
            (6_001, 20_000_999, 20_000_000),
            (5_000, 49_999_000, 0),
            (5_000, 50_000_000, 50_000_000),
        ] {
            let q = quote(ASK, price, SIZE + missing);
            let p = keep(&[q], &[rests("A", ASK, price, SIZE)]).expect("it stays");
            let placed: Vec<i64> = p.place.iter().map(|q| q.size).collect();
            let expected: Vec<i64> = (added > 0).then_some(added).into_iter().collect();
            assert_eq!(placed, expected, "{price} {missing}");
            assert_eq!(p.after, [quote(ASK, price, SIZE + added)]);
            assert_eq!(p.counts[1], counts(1, placed.len(), 0, 0));
        }
    }

    #[test]
    fn the_orders_at_one_price_stay_or_come_off_together() {
        let two = [rests("A1", ASK, 6_001, SIZE), rests("A2", ASK, 6_001, SIZE)];
        let p = keep(&[quote(ASK, 6_001, 2 * SIZE)], &two).expect("both stay");
        assert_eq!(p.counts[1], counts(2, 0, 0, 0));
        // More than wanted between them: two would come off, one go on.
        let quotes = [quote(BID, 5_999, SIZE), quote(ASK, 6_001, SIZE)];
        let resting = [rests("B", BID, 5_999, SIZE), two[0], two[1]];
        assert_eq!(keep(&quotes, &resting), None);
    }

    #[test]
    fn a_list_keeps_no_order_when_none_can_stay_or_a_side_takes_off_more_than_it_places() {
        // None at a quote's price, and an order of the other side there.
        let quotes = [quote(BID, 5_999, SIZE)];
        assert_eq!(keep(&quotes, &[rests("B", BID, 5_998, SIZE)]), None);
        assert_eq!(keep(&quotes, &[rests("A", ASK, 5_999, SIZE)]), None);
        assert_eq!(keep(&quotes, &[]), None);
        // The bids take one off and place none, whatever the asks place.
        let quotes = [
            quote(BID, 5_999, SIZE),
            quote(ASK, 6_001, SIZE),
            quote(ASK, 6_002, SIZE),
        ];
        let resting = [rests("B1", BID, 5_999, SIZE), rests("B2", BID, 5_998, SIZE)];
        assert_eq!(keep(&quotes, &resting), None);
        assert!(keep(&quotes, &resting[..1]).is_some());
    }

    #[test]
    fn a_list_keeps_no_order_when_more_than_32_would_rest() {
        // `n` quotes of 0.06 SOL, half of each resting: 2n orders after.
        let half_there = |n: i64| {
            let quotes: Vec<Quote> = (1..=n).map(|k| quote(ASK, 6_000 + k, 2 * SIZE)).collect();
            let resting: Vec<Rests> = (1..=n)
                .map(|k| rests(&format!("A{k}"), ASK, 6_000 + k, SIZE))
                .collect();
            keep(&quotes, &resting)
        };
        let p = half_there(16).expect("32 rest");
        assert_eq!(p.counts[1], counts(16, 16, 0, 0));
        assert_eq!(half_there(17), None);
    }
}
