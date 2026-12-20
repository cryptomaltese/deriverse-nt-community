//! The ladder mode's drawing at a decision: each side's budget capped by the
//! band and by half the account's balance, the ladder drawn as the `draw`
//! command draws it around the fair price, then the quotes at or through
//! the venue's opposite touch, and those of a side the gate withholds,
//! taken out; and the `ladder` event of a list. Raw units as [`ladder`]'s.
//! README, "Ladder mode".

use deriverse_nt::common::resting::{
    ask_on_step, bid_on_step, instr0_min_qty_raw, spot_price_step_raw,
};
use deriverse_nt::tx::build::qty_to_raw;
use serde_json::{json, Value};

use crate::cli::{ASSET_DECS, CRNCY_DECS, DRAW_SIZE_STEP_SOL};
use crate::config::{Numbers, MIN_QTY_SOL};
use crate::fair::only_own;
use crate::gate::Admit;
use crate::inventory::Band;
use crate::ladder::{self, DrawError, Quote, Side, Venue, ASK, BID};
use crate::ladder_list::Trigger;
use crate::price::from_raw;

/// 10⁻¹⁸ USD (nano-SOL × a raw price) in 10⁻⁶ USDC.
const NOTIONAL_PER_USDC_RAW: i128 = 1_000_000_000_000;

/// The account's balances, free plus locked: nano-SOL and 10⁻⁶ USDC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Balances {
    pub sol: i64,
    pub usdc: i64,
}

/// What a decision draws from: the fair price (the centre), the venue's
/// touch as last seen and the size at each side of it (nano-SOL), each
/// side's nearest resting quote of the strategy (price, remaining quantity
/// in nano-SOL; none in dry-run), the inventory and its band (nano-SOL), the
/// balances (none: no balance cap), and the numbers in force.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Inputs {
    pub centre: i64,
    pub venue_bid: i64,
    pub venue_ask: i64,
    pub venue_bid_size: i64,
    pub venue_ask_size: i64,
    pub own_bid: Option<(i64, i64)>,
    pub own_ask: Option<(i64, i64)>,
    pub inventory: i64,
    pub band: Band,
    pub balances: Option<Balances>,
    pub numbers: Numbers,
}

/// One decision's ladder: the centre and its step, each side's capped
/// budget (the bid's 10⁻⁶ USDC, the ask's nano-SOL), the quotes to send, the
/// quotes under their minimum, those taken out as crossing the touch or as
/// of a side the gate withholds, each bids then asks, nearest first; and
/// `draw`'s refusal, with no quote.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Drawing {
    pub centre: i64,
    pub step: i64,
    pub budgets: [i64; 2],
    pub quotes: Vec<Quote>,
    pub dropped: Vec<Quote>,
    pub crossing: Vec<Quote>,
    pub withheld: Vec<Quote>,
    pub error: Option<DrawError>,
}

/// The `draw` command's venue at `centre` when no flag is given: the venue's
/// step at the centre, a size step of 0.000001 SOL, a minimum of 0.02 SOL.
#[must_use]
pub fn ladder_venue(centre: i64) -> Venue {
    Venue {
        price_step: spot_price_step_raw(centre),
        size_step: qty_to_raw(DRAW_SIZE_STEP_SOL, ASSET_DECS),
        min_size: qty_to_raw(MIN_QTY_SOL, ASSET_DECS),
        asset_decs: ASSET_DECS,
        crncy_decs: CRNCY_DECS,
    }
}

/// Each side's budget, bid then ask, capped: the ask's at the room above
/// the band's lower edge, max(0, I − (T − W)); the bid's at the room below
/// its upper edge, max(0, T + W − I), priced at the far bid level's grid
/// price on `step` (0 when that price is ≤ 0, or the bid's count is 0); each
/// at half its currency's balance when there are balances.
#[must_use]
pub fn caps(i: &Inputs, step: i64) -> [i64; 2] {
    let (bid, ask) = (i.numbers.bid, i.numbers.ask);
    let half = |balance: i64| i128::from(balance).div_euclid(2);
    let inventory = i128::from(i.inventory);
    let mut ask_cap = i128::from(ask.budget).min((inventory - i128::from(i.band.lower())).max(0));
    let far = i128::from(bid_on_step(ladder::level_price(
        i.centre, BID, bid.far, step,
    )));
    let mut bid_cap = if bid.count == 0 || far <= 0 {
        0
    } else {
        let room = (i128::from(i.band.upper()) - inventory).max(0);
        i128::from(bid.budget).min(room * far / NOTIONAL_PER_USDC_RAW)
    };
    if let Some(b) = i.balances {
        bid_cap = bid_cap.min(half(b.usdc));
        ask_cap = ask_cap.min(half(b.sol));
    }
    // Each at most its budget, an `i64`.
    [bid_cap as i64, ask_cap as i64]
}

/// The ladder of `i`: [`caps`] on the venue's step at the centre, then
/// [`ladder::draw`] on [`ladder_venue`] with the venue's step and minimum
/// functions, then each bid at or above the venue's ask and each ask at or
/// below its bid moved to `crossing`, order kept. A side of the touch that
/// holds only the strategy's own quote ([`only_own`]), which the list takes
/// off first, is crossed only through: a bid above that ask, an ask below
/// that bid.
#[must_use]
pub fn draw_ladder(i: &Inputs) -> Drawing {
    let venue = ladder_venue(i.centre);
    let budgets = caps(i, venue.price_step);
    let mut d = Drawing {
        centre: i.centre,
        step: venue.price_step,
        budgets,
        ..Drawing::default()
    };
    let bid = Side {
        budget: budgets[0],
        ..i.numbers.bid
    };
    let ask = Side {
        budget: budgets[1],
        ..i.numbers.ask
    };
    match ladder::draw(
        i.centre,
        bid,
        ask,
        venue,
        &spot_price_step_raw,
        &instr0_min_qty_raw,
    ) {
        Err(e) => d.error = Some(e),
        Ok(drawn) => {
            d.dropped = drawn.dropped;
            let own_ask = only_own(i.own_ask, i.venue_ask, i.venue_ask_size);
            let own_bid = only_own(i.own_bid, i.venue_bid, i.venue_bid_size);
            for q in drawn.quotes {
                let crosses = match (q.side == BID, own_ask, own_bid) {
                    (true, true, _) => q.price > i.venue_ask,
                    (true, false, _) => q.price >= i.venue_ask,
                    (false, _, true) => q.price < i.venue_bid,
                    (false, _, false) => q.price <= i.venue_bid,
                };
                if crosses {
                    d.crossing.push(q);
                } else {
                    d.quotes.push(q);
                }
            }
        }
    }
    d
}

/// The nearest quote of each side of `d.quotes`: the highest bid, the
/// lowest ask.
#[must_use]
pub fn nearest(d: &Drawing) -> [Option<Quote>; 2] {
    let of = |side: u8| d.quotes.iter().filter(move |q| q.side == side);
    [
        of(BID).max_by_key(|q| q.price).copied(),
        of(ASK).min_by_key(|q| q.price).copied(),
    ]
}

/// Each quote of a side `admit` does not admit moved from `d.quotes` to
/// `d.withheld`, order kept.
pub fn withhold(d: &mut Drawing, admit: Admit) {
    let (kept, withheld): (Vec<Quote>, Vec<Quote>) = std::mem::take(&mut d.quotes)
        .into_iter()
        .partition(|q| if q.side == BID { admit.bid } else { admit.ask });
    d.quotes = kept;
    d.withheld.extend(withheld);
}

/// The first level of `s` (its [`ladder::levels`]) of `side` around
/// `centre` on `step` whose grid price is `price`: none when no level's is.
#[must_use]
pub fn level_of(centre: i64, side: u8, s: &Side, step: i64, price: i64) -> Option<u32> {
    let on_grid = |p: i64| {
        if side == BID {
            bid_on_step(p)
        } else {
            ask_on_step(p)
        }
    };
    ladder::levels(s.near, s.far, s.count)
        .into_iter()
        .find(|k| on_grid(ladder::level_price(centre, side, *k, step)) == price)
}

/// The index of `centre` on a grid of `step` (> 0): ⌊centre / step⌋.
#[must_use]
pub fn grid_index(centre: i64, step: i64) -> i64 {
    centre.div_euclid(step)
}

/// The `ladder` event of the list `d` of `numbers` that `trigger` sends,
/// `seq` the steer file's (none: the config's numbers): the centre and its
/// step (USD), the capped budgets (the bid's USDC, the ask's SOL), and each
/// quote of `quotes`, `dropped`, `crossing` and `withheld` as its side, its
/// level ([`level_of`]), its price (USD) and its size (SOL).
#[must_use]
pub fn ladder_line(
    ts: u64,
    d: &Drawing,
    numbers: &Numbers,
    trigger: Trigger,
    seq: Option<u64>,
) -> Value {
    let display = |raw: i64, decs: u32| raw as f64 / 10_f64.powi(decs as i32);
    let quotes = |qs: &[Quote]| -> Vec<Value> {
        qs.iter()
            .map(|q| {
                let (word, s) = if q.side == BID {
                    ("bid", &numbers.bid)
                } else {
                    ("ask", &numbers.ask)
                };
                json!({
                    "side": word,
                    "level": level_of(d.centre, q.side, s, d.step, q.price),
                    "price": from_raw(q.price),
                    "size": display(q.size, ASSET_DECS),
                })
            })
            .collect()
    };
    json!({
        "ts": ts, "kind": "ladder", "trigger": trigger.as_str(), "seq": seq,
        "centre": from_raw(d.centre), "step": from_raw(d.step),
        "budget": {
            "bid": display(d.budgets[0], CRNCY_DECS),
            "ask": display(d.budgets[1], ASSET_DECS),
        },
        "quotes": quotes(&d.quotes),
        "dropped": quotes(&d.dropped),
        "crossing": quotes(&d.crossing),
        "withheld": quotes(&d.withheld),
    })
}

#[cfg(test)]
mod tests {
    use deriverse_nt::tx::build::qty_to_raw;

    use super::*;
    use crate::cli::{self, Command};
    use crate::price::to_raw;

    /// The raw price of `text`.
    fn px(text: &str) -> i64 {
        to_raw(text.parse().expect("a price"))
    }

    /// nano-SOL of `text` SOL.
    fn sol(text: &str) -> i64 {
        qty_to_raw(text.parse().expect("a quantity"), 9)
    }

    /// 10⁻⁶ USDC of `text` USDC.
    fn usdc(text: &str) -> i64 {
        qty_to_raw(text.parse().expect("an amount"), 6)
    }

    fn side(near: u32, far: u32, tilt: u32, budget: i64, count: u32) -> Side {
        Side {
            near,
            far,
            tilt,
            budget,
            count,
        }
    }

    /// A side of no quote.
    const NONE: Side = Side {
        near: 1,
        far: 1,
        tilt: 10_000,
        budget: 0,
        count: 0,
    };

    fn quote(side: u8, price: &str, size: &str) -> Quote {
        Quote {
            side,
            price: px(price),
            size: sol(size),
        }
    }

    /// Inputs around `centre` with a touch that nothing crosses and no own
    /// quote at it, a band of ±500 SOL at its target and no balance.
    fn inputs(centre: &str, bid: Side, ask: Side) -> Inputs {
        Inputs {
            centre: px(centre),
            venue_bid: 1,
            venue_ask: i64::MAX,
            venue_bid_size: sol("1"),
            venue_ask_size: sol("1"),
            own_bid: None,
            own_ask: None,
            inventory: sol("500"),
            band: Band {
                target: sol("500"),
                half_width: sol("500"),
            },
            balances: None,
            numbers: Numbers { bid, ask },
        }
    }

    /// The `draw` command of `centre`, `bid` and `ask`, as parsed.
    fn draw_command(centre: &str, bid: &str, ask: &str) -> (i64, Side, Side, Venue) {
        let argv: Vec<String> = [
            "drv-quoter",
            "draw",
            "--centre",
            centre,
            "--bid",
            bid,
            "--ask",
            ask,
        ]
        .iter()
        .map(|s| (*s).to_owned())
        .collect();
        let Command::Draw {
            centre,
            bid,
            ask,
            venue,
        } = cli::parse(&argv).expect("parses").command
        else {
            panic!("not draw");
        };
        (centre, bid, ask, venue)
    }

    #[test]
    fn the_ladder_draws_on_the_draw_tool_s_venue() {
        for c in ["49.99", "59.34", "100.02"] {
            let (centre, _, _, venue) = draw_command(c, "1,1,10000,1,1", "1,1,10000,0.02,1");
            assert_eq!(centre, px(c), "{c}");
            assert_eq!(ladder_venue(centre), venue, "{c}");
        }
        assert_eq!(ladder_venue(px("59.34")).size_step, 1_000);
        assert_eq!(ladder_venue(px("59.34")).min_size, 20_000_000);
    }

    /// The fixture of the `draw` command's test: one bid of 1.1 USDC at
    /// level 2, 0.06 SOL over ask levels 1 to 3 at a tilt of 0.5.
    #[test]
    fn draw_ladder_is_draw_on_the_draw_tool_s_arguments() {
        let (centre, bid, ask, venue) =
            draw_command("55.002", "2,2,10000,1.1,1", "1,3,5000,0.06,3");
        let i = Inputs {
            centre,
            venue_bid: px("54.90"),
            venue_ask: px("55.10"),
            inventory: sol("1"),
            band: Band {
                target: sol("1"),
                half_width: sol("0.5"),
            },
            balances: None,
            numbers: Numbers { bid, ask },
            ..inputs("55.002", bid, ask)
        };
        let d = draw_ladder(&i);
        assert_eq!(
            d.quotes,
            [
                quote(BID, "54.995", "0.020001"),
                quote(ASK, "55.010", "0.02"),
                quote(ASK, "55.015", "0.03"),
            ]
        );
        assert_eq!(d.dropped, [quote(ASK, "55.005", "0.01")]);
        assert!(d.crossing.is_empty() && d.withheld.is_empty());
        assert_eq!(d.error, None);
        assert_eq!((d.centre, d.step), (centre, 5_000_000));
        assert_eq!(d.budgets, [bid.budget, ask.budget]);
        let drawn = ladder::draw(
            centre,
            bid,
            ask,
            venue,
            &spot_price_step_raw,
            &instr0_min_qty_raw,
        )
        .expect("drawn");
        assert_eq!((d.quotes, d.dropped), (drawn.quotes, drawn.dropped));
    }

    #[test]
    fn caps_take_the_least_of_budget_band_and_half_balance() {
        let i = Inputs {
            inventory: sol("0.661"),
            band: Band {
                target: sol("0.75"),
                half_width: sol("0.6"),
            },
            balances: Some(Balances {
                sol: sol("0.661"),
                usdc: usdc("113.25"),
            }),
            ..inputs(
                "59.34",
                side(1, 16, 10_000, usdc("50"), 16),
                side(1, 16, 10_000, sol("0.64"), 16),
            )
        };
        // The bid: 0.689 SOL of room at the far level's 59.26; the ask: 0.511
        // of room, half of 0.661.
        assert_eq!(caps(&i, 5_000_000), [40_830_140, 330_500_000]);
        // Without balances: the band.
        let i = Inputs {
            balances: None,
            ..i
        };
        assert_eq!(caps(&i, 5_000_000), [40_830_140, 511_000_000]);
        // The budget when it is the least.
        let small = Inputs {
            numbers: Numbers {
                bid: side(1, 16, 10_000, usdc("2.5"), 16),
                ask: side(1, 16, 10_000, sol("0.05"), 16),
            },
            ..i
        };
        assert_eq!(caps(&small, 5_000_000), [2_500_000, 50_000_000]);
    }

    #[test]
    fn at_a_band_edge_the_side_that_moves_toward_it_has_no_budget() {
        let band = Band {
            target: sol("1"),
            half_width: sol("0.5"),
        };
        let at = |inventory: i64, bid: Side| Inputs {
            inventory,
            band,
            ..inputs("59.34", bid, side(1, 4, 10_000, sol("0.08"), 4))
        };
        let bid = side(1, 4, 10_000, usdc("4.8"), 4);
        let upper = at(band.upper(), bid);
        assert_eq!(caps(&upper, 5_000_000)[0], 0);
        let d = draw_ladder(&upper);
        assert!(d.quotes.iter().all(|q| q.side == ASK), "{d:?}");
        assert_eq!(d.quotes.len(), 4);
        let lower = at(band.lower(), bid);
        assert_eq!(caps(&lower, 5_000_000)[1], 0);
        let d = draw_ladder(&lower);
        assert!(d.quotes.iter().all(|q| q.side == BID), "{d:?}");
        assert_eq!(d.quotes.len(), 4);
        let no_bid = at(band.target, side(1, 4, 10_000, usdc("4.8"), 0));
        assert_eq!(caps(&no_bid, 5_000_000)[0], 0);
    }

    /// Every ladder of the sweep at `inventory` on `band`, each side alone:
    /// `(bid quotes, ask quotes)`, crossing ones included.
    fn sweep(
        inventory: i64,
        band: Band,
        balances: Option<Balances>,
    ) -> Vec<(Vec<Quote>, Vec<Quote>)> {
        let mut out = Vec::new();
        for centre in ["50.012", "59.34", "100.02"] {
            for far in 1..=40 {
                for count in 1..=16 {
                    for tilt in [0, 5_000, 10_000, 15_000, 20_000] {
                        let at = |bid: Side, ask: Side| {
                            let d = draw_ladder(&Inputs {
                                inventory,
                                band,
                                balances,
                                ..inputs(centre, bid, ask)
                            });
                            assert_eq!(d.error, None, "{centre} {far} {count} {tilt}");
                            [d.quotes, d.crossing].concat()
                        };
                        let bids = at(side(1, far, tilt, usdc("1000"), count), NONE);
                        let asks = at(NONE, side(1, far, tilt, sol("10"), count));
                        out.push((bids, asks));
                    }
                }
            }
        }
        out
    }

    #[test]
    fn a_side_filled_whole_stays_inside_the_band() {
        let band = Band {
            target: sol("1"),
            half_width: sol("0.5"),
        };
        // 0.06 SOL of room before the upper edge, for the bids.
        for (bids, _) in sweep(sol("1.44"), band, None) {
            let sum: i64 = bids.iter().map(|q| q.size).sum();
            assert!(sum <= 60_000_000, "{bids:?}");
            assert!(bids.iter().all(|q| q.side == BID));
        }
        // 0.06 SOL of room above the lower edge, for the asks.
        for (_, asks) in sweep(sol("0.56"), band, None) {
            let sum: i64 = asks.iter().map(|q| q.size).sum();
            assert!(sum <= 60_000_000, "{asks:?}");
            assert!(asks.iter().all(|q| q.side == ASK));
        }
    }

    #[test]
    fn each_side_is_at_most_half_its_balance() {
        let balances = Balances {
            sol: sol("0.661"),
            usdc: usdc("113.25"),
        };
        let wide = Band {
            target: sol("500"),
            half_width: sol("500"),
        };
        let mut quoted = 0;
        for (bids, asks) in sweep(sol("500"), wide, Some(balances)) {
            // Size × price: 10⁻¹⁸ USDC.
            let notional: i128 = bids
                .iter()
                .map(|q| i128::from(q.size) * i128::from(q.price))
                .sum();
            assert!(notional <= 56_625_000 * 1_000_000_000_000, "{bids:?}");
            let sum: i64 = asks.iter().map(|q| q.size).sum();
            assert!(sum <= 330_500_000, "{asks:?}");
            quoted += bids.len() + asks.len();
        }
        assert!(quoted > 0);
    }

    #[test]
    fn a_quote_at_or_through_the_opposite_touch_is_taken_out() {
        let asks = Inputs {
            venue_bid: px("59.35"),
            venue_ask: px("59.40"),
            ..inputs("59.34", NONE, side(1, 4, 10_000, sol("0.08"), 4))
        };
        let d = draw_ladder(&asks);
        assert_eq!(
            d.crossing,
            [quote(ASK, "59.345", "0.02"), quote(ASK, "59.35", "0.02")]
        );
        assert_eq!(
            d.quotes,
            [quote(ASK, "59.355", "0.02"), quote(ASK, "59.36", "0.02")]
        );
        let bids = Inputs {
            venue_bid: px("59.28"),
            venue_ask: px("59.33"),
            ..inputs("59.34", side(1, 4, 10_000, usdc("4.8"), 4), NONE)
        };
        let d = draw_ladder(&bids);
        let prices = |qs: &[Quote]| qs.iter().map(|q| q.price).collect::<Vec<i64>>();
        assert_eq!(prices(&d.crossing), [px("59.335"), px("59.33")]);
        assert_eq!(prices(&d.quotes), [px("59.325"), px("59.32")]);
        assert!(d.crossing.iter().all(|q| q.side == BID));
        for (i, d) in [(asks, draw_ladder(&asks)), (bids, d)] {
            for q in &d.quotes {
                assert!(
                    (q.side == BID && q.price < i.venue_ask)
                        || (q.side == ASK && q.price > i.venue_bid),
                    "{q:?}"
                );
            }
        }
    }

    #[test]
    fn a_quote_at_a_touch_that_is_only_our_own_resting_quote_stays() {
        let prices = |qs: &[Quote]| qs.iter().map(|q| q.price).collect::<Vec<i64>>();
        // Our ask alone at the venue's ask, 59.33: the list takes it off
        // first, so a bid there crosses nothing; a bid above it may.
        let ours = Inputs {
            venue_bid: px("59.28"),
            venue_ask: px("59.33"),
            venue_ask_size: sol("0.02"),
            own_ask: Some((px("59.33"), sol("0.02"))),
            ..inputs("59.34", side(1, 4, 10_000, usdc("4.8"), 4), NONE)
        };
        let d = draw_ladder(&ours);
        assert_eq!(prices(&d.crossing), [px("59.335")]);
        assert_eq!(prices(&d.quotes), [px("59.33"), px("59.325"), px("59.32")]);
        // Another participant there too: more than our leaves.
        let shared = Inputs {
            venue_ask_size: sol("0.02") + 1,
            ..ours
        };
        let d = draw_ladder(&shared);
        assert_eq!(prices(&d.crossing), [px("59.335"), px("59.33")]);
        // Our nearest ask elsewhere: the touch is another participant's.
        let elsewhere = Inputs {
            own_ask: Some((px("59.34"), sol("1"))),
            ..ours
        };
        assert_eq!(prices(&draw_ladder(&elsewhere).crossing).len(), 2);
        // The mirror: our bid alone at the venue's bid, 59.35.
        let ours = Inputs {
            venue_bid: px("59.35"),
            venue_ask: px("59.40"),
            venue_bid_size: sol("0.02"),
            own_bid: Some((px("59.35"), sol("0.02"))),
            ..inputs("59.34", NONE, side(1, 4, 10_000, sol("0.08"), 4))
        };
        let d = draw_ladder(&ours);
        assert_eq!(prices(&d.crossing), [px("59.345")]);
        assert_eq!(prices(&d.quotes), [px("59.35"), px("59.355"), px("59.36")]);
        let shared = Inputs {
            venue_bid_size: sol("0.02") + 1,
            ..ours
        };
        let d = draw_ladder(&shared);
        assert_eq!(prices(&d.crossing), [px("59.345"), px("59.35")]);
    }

    #[test]
    fn the_gate_sees_the_nearest_and_a_withheld_side_is_taken_out() {
        let i = Inputs {
            venue_bid: px("59.35"),
            venue_ask: px("59.40"),
            ..inputs(
                "59.34",
                side(1, 4, 10_000, usdc("4.8"), 4),
                side(1, 4, 10_000, sol("0.08"), 4),
            )
        };
        let mut d = draw_ladder(&i);
        let [bid, ask] = nearest(&d);
        assert_eq!(bid.map(|q| q.price), Some(px("59.335")));
        // The nearest ask that does not cross.
        assert_eq!(ask, Some(quote(ASK, "59.355", "0.02")));
        let before = d.clone();
        withhold(
            &mut d,
            Admit {
                bid: true,
                ask: true,
            },
        );
        assert_eq!(d, before);
        withhold(
            &mut d,
            Admit {
                bid: false,
                ask: true,
            },
        );
        assert_eq!(
            d.withheld,
            before
                .quotes
                .iter()
                .copied()
                .filter(|q| q.side == BID)
                .collect::<Vec<Quote>>()
        );
        assert_eq!(d.withheld.len(), 4);
        assert_eq!(
            d.quotes,
            [quote(ASK, "59.355", "0.02"), quote(ASK, "59.36", "0.02")]
        );
        assert_eq!(d.crossing, before.crossing);
        assert_eq!(nearest(&d)[0], None);
        assert_eq!(nearest(&Drawing::default()), [None, None]);
    }

    /// The `draw` command's moved levels around 49.99: ask levels 6 and 7
    /// land on 50.005, 8 to 10 on 50.010.
    #[test]
    fn each_quote_names_its_nearest_level() {
        let ask = side(1, 10, 10_000, sol("0.5"), 10);
        let c = px("49.99");
        let step = spot_price_step_raw(c);
        assert_eq!(step, 2_000_000);
        assert_eq!(level_of(c, ASK, &ask, step, px("49.992")), Some(1));
        assert_eq!(level_of(c, ASK, &ask, step, px("50.005")), Some(6));
        assert_eq!(level_of(c, ASK, &ask, step, px("50.010")), Some(8));
        assert_eq!(level_of(c, ASK, &ask, step, px("50.015")), None);
        let bid = side(2, 2, 10_000, usdc("1.1"), 1);
        assert_eq!(
            level_of(px("55.002"), BID, &bid, 5_000_000, px("54.995")),
            Some(2)
        );
    }

    #[test]
    fn a_refused_draw_is_a_drawing_with_no_quote() {
        let d = draw_ladder(&inputs(
            "59.34",
            side(1, 20_000, 10_000, usdc("4.8"), 2),
            side(1, 4, 10_000, sol("0.08"), 4),
        ));
        assert_eq!(d.error, Some(DrawError::NoPrice));
        assert!(d.quotes.is_empty() && d.dropped.is_empty() && d.crossing.is_empty());
    }

    #[test]
    fn the_ladder_line_names_each_quote_s_level_and_the_trigger() {
        let (centre, bid, ask, _) = draw_command("55.002", "2,2,10000,1.1,1", "1,3,5000,0.06,3");
        let numbers = Numbers { bid, ask };
        let d = draw_ladder(&Inputs {
            centre,
            venue_bid: px("54.90"),
            venue_ask: px("55.10"),
            inventory: sol("1"),
            band: Band {
                target: sol("1"),
                half_width: sol("0.5"),
            },
            balances: None,
            numbers,
            ..inputs("55.002", bid, ask)
        });
        let line = ladder_line(5, &d, &numbers, Trigger::Centre, None);
        assert_eq!(
            line["quotes"],
            json!([
                {"side": "bid", "level": 2, "price": 54.995, "size": 0.020001},
                {"side": "ask", "level": 2, "price": 55.010, "size": 0.02},
                {"side": "ask", "level": 3, "price": 55.015, "size": 0.03},
            ])
        );
        assert_eq!(
            line["dropped"],
            json!([{"side": "ask", "level": 1, "price": 55.005, "size": 0.01}])
        );
        assert_eq!(line["crossing"], json!([]));
        assert_eq!(line["withheld"], json!([]));
        assert_eq!(line["trigger"], "centre");
        assert_eq!(line["seq"], Value::Null);
        assert_eq!(
            (&line["ts"], &line["kind"], &line["centre"], &line["step"]),
            (&json!(5), &json!("ladder"), &json!(55.002), &json!(0.005))
        );
        assert_eq!(line["budget"], json!({"bid": 1.1, "ask": 0.06}));
        let line = ladder_line(5, &d, &numbers, Trigger::Numbers, Some(7));
        assert_eq!(
            (&line["trigger"], &line["seq"]),
            (&json!("numbers"), &json!(7))
        );
    }

    #[test]
    fn the_grid_index_counts_on_the_step_given() {
        assert_eq!(grid_index(49_999_000_000, 2_000_000), 24_999);
        assert_eq!(grid_index(50_003_000_000, 2_000_000), 25_001);
        assert_eq!(grid_index(50_004_000_000, 5_000_000), 10_000);
        assert_eq!(grid_index(49_996_000_000, 5_000_000), 9_999);
    }
}
