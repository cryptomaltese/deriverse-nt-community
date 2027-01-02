//! The ladder mode's drawing at a decision: each side's budget capped by the
//! band, by half the account's balance and by what is left of its total
//! amount, the ladder drawn as the `draw` command draws it, each side around
//! the centre it stands at ([`Stand`]; a capped side with a quote under its
//! minimum at a lower count), then the quotes at or through the venue's
//! opposite touch, those a limit puts out of reach, and those of a side the
//! gate withholds, taken out; and the `ladder` event of a list. Raw units as [`ladder`]'s. README, "Ladder
//! mode".

use deriverse_nt::common::resting::{instr0_min_qty_raw, spot_price_step_raw};
use deriverse_nt::tx::build::qty_to_raw;
use serde_json::{json, Value};

use crate::cli::{ASSET_DECS, CRNCY_DECS, DRAW_SIZE_STEP_SOL};
use crate::config::{Numbers, MIN_QTY_SOL};
use crate::fair::only_own;
use crate::gate::Admit;
use crate::inventory::Band;
use crate::keep::Counts;
use crate::ladder::{self, DrawError, Drawn, Quote, Side, Venue, ASK, BID};
use crate::ladder_list::Trigger;
use crate::price::from_raw;
use crate::stand::{on_step, out_of_reach, stands, Stand};

/// 10⁻¹⁸ USD (nano-SOL × a raw price) in 10⁻⁶ USDC.
const NOTIONAL_PER_USDC_RAW: i128 = 1_000_000_000_000;

/// The account's balances, free plus locked: nano-SOL and 10⁻⁶ USDC; and
/// whether they are `behind`: a fill was booked since the account was read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Balances {
    pub sol: i64,
    pub usdc: i64,
    pub behind: bool,
}

/// What a decision draws from: the fair price (the centre), the venue's
/// touch as last seen and the size at each side of it (nano-SOL), each
/// side's nearest resting price of the strategy and what its orders there
/// have left (nano-SOL; none in dry-run), the inventory and its band (nano-SOL), the
/// balances (none: no balance cap), what each side, bid then ask, may still
/// trade (10⁻⁶ USDC, nano-SOL; none: no limit), and the numbers in force.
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
    pub left: [Option<i64>; 2],
    pub numbers: Numbers,
}

/// One decision's ladder: the centre and its step, where each side stands
/// (none: a side of no quote), each side's capped budget (the bid's 10⁻⁶
/// USDC, the ask's nano-SOL), whether the balances that cap them are behind a
/// fill, and the count it is drawn at, the quotes to send,
/// the quotes under their minimum, those taken out as crossing the touch, as
/// out of reach or as of a side the gate withholds, each bids then asks,
/// nearest first; and `draw`'s refusal, with no quote.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Drawing {
    pub centre: i64,
    pub step: i64,
    pub stands: [Option<Stand>; 2],
    pub budgets: [i64; 2],
    pub behind: bool,
    pub counts: [u32; 2],
    pub quotes: Vec<Quote>,
    pub dropped: Vec<Quote>,
    pub crossing: Vec<Quote>,
    pub too_far: Vec<Quote>,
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
/// price where the bids stand (0 when that price is ≤ 0, or they stand nowhere); each
/// at half its currency's balance when there are balances, and at what the
/// side may still trade when that is limited.
#[must_use]
pub fn caps(i: &Inputs, stands: [Option<Stand>; 2]) -> [i64; 2] {
    let (bid, ask) = (i.numbers.bid, i.numbers.ask);
    let half = |balance: i64| i128::from(balance).div_euclid(2);
    let inventory = i128::from(i.inventory);
    let mut ask_cap = i128::from(ask.budget).min((inventory - i128::from(i.band.lower())).max(0));
    let far = stands[usize::from(BID)].map_or(0, |s| {
        i128::from(on_step(
            BID,
            ladder::level_price(s.centre, BID, bid.far, s.step),
        ))
    });
    let mut bid_cap = if far <= 0 {
        0
    } else {
        let room = (i128::from(i.band.upper()) - inventory).max(0);
        i128::from(bid.budget).min(room * far / NOTIONAL_PER_USDC_RAW)
    };
    if let Some(b) = i.balances {
        bid_cap = bid_cap.min(half(b.usdc));
        ask_cap = ask_cap.min(half(b.sol));
    }
    let [bid_left, ask_left] = i.left.map(|l| l.map_or(i128::MAX, i128::from));
    // Each at most its budget, an `i64`.
    [bid_cap.min(bid_left) as i64, ask_cap.min(ask_left) as i64]
}

/// Whether a side of the ladder that rests, `sizes` (nano-SOL, the bids then
/// the asks), would take the inventory outside the band when filled whole. A
/// fill of the ladder at rest moves `inventory` by what it takes off `sizes`,
/// so it never makes this true; a fill booked while a list drawn before it
/// was in flight can. A side with nothing resting takes the inventory
/// nowhere, wherever it is.
#[must_use]
pub fn past_band(sizes: [i64; 2], inventory: i64, band: Band) -> bool {
    let room = [band.upper() - inventory, inventory - band.lower()];
    (0..2).any(|k| sizes[k] > room[k].max(0))
}

/// [`ladder::draw`] of each of `sides` where it stands, on [`ladder_venue`] at
/// its step, with the venue's step and minimum functions. A side that stands
/// nowhere has no quote.
fn draw(stands: [Option<Stand>; 2], sides: [Side; 2]) -> Result<Drawn, DrawError> {
    ladder::check_numbers(sides[0], sides[1])?;
    let mut drawn = Drawn::default();
    for (k, stand) in stands.into_iter().enumerate() {
        let Some(Stand { centre, step, .. }) = stand else {
            continue;
        };
        let [bid, ask] = alone(sides, k, sides[k].count);
        let venue = Venue {
            price_step: step,
            ..ladder_venue(centre)
        };
        let side = ladder::draw(
            centre,
            bid,
            ask,
            venue,
            &spot_price_step_raw,
            &instr0_min_qty_raw,
        )?;
        drawn.quotes.extend(side.quotes);
        drawn.dropped.extend(side.dropped);
        drawn.moved.extend(side.moved);
    }
    Ok(drawn)
}

/// `sides` with side `k` alone, at `count` quotes.
fn alone(sides: [Side; 2], k: usize, count: u32) -> [Side; 2] {
    let mut alone = sides.map(|s| Side { count: 0, ..s });
    alone[k].count = count;
    alone
}

/// Whether `budget` funds one quote of side `k` (0 the bid, 1 the ask) of
/// `numbers`, the fair price at `centre`, at its nearest level; so too when no
/// ladder can be drawn there.
#[must_use]
pub fn funds_one(centre: i64, numbers: &Numbers, k: usize, budget: i64) -> bool {
    let mut one = alone([numbers.bid, numbers.ask], k, 1);
    one[k].budget = budget;
    draw(stands(centre, numbers), one).map_or(true, |d| !d.quotes.is_empty())
}

/// The count side `k` (0 the bid, 1 the ask) of `sides`, the numbers at
/// their capped budgets, is drawn at, `dropped` the quotes [`ladder::draw`]
/// drops at their own counts: its own count, unless its budget is under
/// `in_force` (its budget in force) and a quote of it is dropped; then the
/// largest count below its own at which [`ladder::draw`] of the side alone
/// drops none of its quotes, else 1 (where its one quote is dropped).
fn count_drawn(
    stands: [Option<Stand>; 2],
    sides: [Side; 2],
    k: usize,
    in_force: i64,
    dropped: &[Quote],
) -> u32 {
    let side = if k == 0 { BID } else { ASK };
    let own = sides[k].count;
    if sides[k].budget >= in_force || !dropped.iter().any(|q| q.side == side) {
        return own;
    }
    let funds =
        |count: u32| draw(stands, alone(sides, k, count)).is_ok_and(|d| d.dropped.is_empty());
    (1..own).rev().find(|count| funds(*count)).unwrap_or(1)
}

/// The ladder of `i`: where each side [`stands`], [`caps`], then [`draw`],
/// each side at [`count_drawn`], then each bid at or above the venue's ask and
/// each ask at or below its bid moved to `crossing`, and each quote of a side
/// with a limit [`out_of_reach`] to `too_far`, order kept. A side of the touch that holds only the strategy's own quote
/// ([`only_own`]), which the list takes off first, is crossed only through:
/// a bid above that ask, an ask below that bid.
#[must_use]
pub fn draw_ladder(i: &Inputs) -> Drawing {
    let stands = stands(i.centre, &i.numbers);
    let budgets = caps(i, stands);
    let in_force = [i.numbers.bid, i.numbers.ask];
    let mut sides = [0, 1].map(|k| Side {
        budget: budgets[k],
        ..in_force[k]
    });
    let mut drawn = draw(stands, sides);
    let counts = match &drawn {
        Ok(first) => {
            [0, 1].map(|k| count_drawn(stands, sides, k, in_force[k].budget, &first.dropped))
        }
        Err(_) => sides.map(|s| s.count),
    };
    if counts != sides.map(|s| s.count) {
        sides = [0, 1].map(|k| Side {
            count: counts[k],
            ..sides[k]
        });
        drawn = draw(stands, sides);
    }
    let mut d = Drawing {
        centre: i.centre,
        step: spot_price_step_raw(i.centre),
        stands,
        budgets,
        behind: i.balances.is_some_and(|b| b.behind),
        counts,
        ..Drawing::default()
    };
    match drawn {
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
                let limited = i.numbers.limits[usize::from(q.side)].is_some();
                if crosses {
                    d.crossing.push(q);
                } else if limited && out_of_reach(q.side, q.price, i.venue_bid, i.venue_ask) {
                    d.too_far.push(q);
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

/// Whether `d` has a bid, and an ask, left to send.
#[must_use]
pub fn quoted(d: &Drawing) -> [bool; 2] {
    [BID, ASK].map(|side| d.quotes.iter().any(|q| q.side == side))
}

/// [`marks`]'s unit: one whole order.
pub const WHOLE_ORDER: u32 = 10_000;

/// Each side's mark (nano-SOL, the bids' then the asks') for `taken`, a number
/// of orders in 1/[`WHOLE_ORDER`]: the sizes of that many of the side's
/// `quotes`, nearest first, the last one in part (rounded down); all of them when
/// it has no more. 0 for `taken` = 0.
#[must_use]
pub fn marks(quotes: &[Quote], taken: u32) -> [i64; 2] {
    [BID, ASK].map(|side| {
        let (mut left, mut mark) = (taken, 0_i128);
        for q in quotes.iter().filter(|q| q.side == side) {
            let part = left.min(WHOLE_ORDER);
            mark += i128::from(q.size) * i128::from(part) / i128::from(WHOLE_ORDER);
            left -= part;
        }
        i64::try_from(mark).unwrap_or(i64::MAX)
    })
}

/// Each quote of a side `admit` does not admit moved from `d.quotes` and
/// `d.too_far` to `d.withheld`, order kept.
pub fn withhold(d: &mut Drawing, admit: Admit) {
    for quotes in [&mut d.quotes, &mut d.too_far] {
        let (kept, withheld): (Vec<Quote>, Vec<Quote>) = std::mem::take(quotes)
            .into_iter()
            .partition(|q| if q.side == BID { admit.bid } else { admit.ask });
        *quotes = kept;
        d.withheld.extend(withheld);
    }
}

/// Whether each side of `d`, the bids then the asks, has every quote it could
/// send out of reach.
#[must_use]
pub fn out_of_reach_whole(d: &Drawing) -> [bool; 2] {
    let quoted = quoted(d);
    [BID, ASK].map(|side| !quoted[usize::from(side)] && d.too_far.iter().any(|q| q.side == side))
}

/// The first level of `s` (its [`ladder::levels`]) of `side` around
/// `centre` on `step` whose grid price is `price`: none when no level's is.
#[must_use]
pub fn level_of(centre: i64, side: u8, s: &Side, step: i64, price: i64) -> Option<u32> {
    ladder::levels(s.near, s.far, s.count)
        .into_iter()
        .find(|k| on_step(side, ladder::level_price(centre, side, *k, step)) == price)
}

/// The `ladder` event of the list `d` of `numbers` that `trigger` sends,
/// `seq` the steer file's (none: the config's numbers): the centre and its
/// step (USD), whether its limit holds each side, the capped budgets (the
/// bid's USDC, the ask's SOL), and each quote of `quotes`, `dropped`,
/// `crossing`, `too_far` and `withheld` as its side, its level ([`level_of`]
/// where its side stands, at the count `d` draws it at), its price (USD) and
/// its size (SOL); `since`, the steps each side moved and what was taken from
/// it since the last list; `orders`, what it does to each side's orders
/// ([`Counts`]), the bids' then the asks'.
#[allow(clippy::too_many_arguments)]
#[must_use]
pub fn ladder_line(
    ts: u64,
    d: &Drawing,
    numbers: &Numbers,
    trigger: Trigger,
    seq: Option<u64>,
    since: Option<([i64; 2], [i64; 2])>,
    mark: Option<[i64; 2]>,
    orders: [Counts; 2],
) -> Value {
    let of = |c: Counts| {
        json!({
            "stayed": c.stayed, "filled_up": c.filled_up, "new": c.new,
            "canceled": c.canceled,
        })
    };
    let sides = |[bid, ask]: [i64; 2]| {
        let sol = |raw: i64| raw as f64 / 10_f64.powi(ASSET_DECS as i32);
        json!({"bid": sol(bid), "ask": sol(ask)})
    };
    let display = |raw: i64, decs: u32| raw as f64 / 10_f64.powi(decs as i32);
    let quotes = |qs: &[Quote]| -> Vec<Value> {
        qs.iter()
            .map(|q| {
                let (word, s) = if q.side == BID {
                    ("bid", numbers.bid)
                } else {
                    ("ask", numbers.ask)
                };
                let drawn = Side {
                    count: d.counts[usize::from(q.side)],
                    ..s
                };
                json!({
                    "side": word,
                    "level": d.stands[usize::from(q.side)]
                        .and_then(|at| level_of(at.centre, q.side, &drawn, at.step, q.price)),
                    "price": from_raw(q.price),
                    "size": display(q.size, ASSET_DECS),
                })
            })
            .collect()
    };
    let [bid_held, ask_held] = d.stands.map(|s| s.is_some_and(|s| s.at_limit));
    json!({
        "ts": ts, "kind": "ladder", "trigger": trigger.as_str(), "seq": seq,
        "centre": from_raw(d.centre), "step": from_raw(d.step),
        "at_limit": {"bid": bid_held, "ask": ask_held},
        "moved": since.map(|([bid, ask], _)| json!({"bid": bid, "ask": ask})),
        "taken": since.map(|(_, taken)| sides(taken)),
        "mark": mark.map(sides),
        "orders": {"bid": of(orders[0]), "ask": of(orders[1])},
        "budget": {
            "bid": display(d.budgets[0], CRNCY_DECS),
            "ask": display(d.budgets[1], ASSET_DECS),
        },
        "quotes": quotes(&d.quotes),
        "dropped": quotes(&d.dropped),
        "crossing": quotes(&d.crossing),
        "too_far": quotes(&d.too_far),
        "withheld": quotes(&d.withheld),
    })
}

#[cfg(test)]
mod tests {
    use deriverse_nt::common::resting::{ask_on_step, bid_on_step};
    use deriverse_nt::tx::build::qty_to_raw;

    use super::*;
    use crate::cli::{self, Command};
    use crate::price::to_raw;

    const NO_ORDERS: [Counts; 2] = [Counts {
        stayed: 0,
        filled_up: 0,
        new: 0,
        canceled: 0,
    }; 2];

    #[test]
    fn a_side_is_past_the_band_when_filled_whole_it_would_leave_it() {
        // From 400 to 600; at 550 the bids have 50 of room, the asks 150.
        let band = Band {
            target: 500,
            half_width: 100,
        };
        assert!(!past_band([50, 150], 550, band));
        assert!(past_band([51, 0], 550, band));
        assert!(past_band([0, 151], 550, band));
        // Above the band already: a bid is past it, no bid is not.
        assert!(past_band([1, 0], 650, band));
        assert!(!past_band([0, 250], 650, band));
        // A fill of what rests takes from it what it adds to the inventory.
        for filled in 0..=50 {
            assert!(!past_band([50 - filled, 150], 550 + filled, band));
        }
        for filled in 0..=150 {
            assert!(!past_band([50, 150 - filled], 550 - filled, band));
        }
    }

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

    /// The numbers of `bid` and `ask`, with no limit.
    fn both(bid: Side, ask: Side) -> Numbers {
        Numbers {
            bid,
            ask,
            limits: [None; 2],
        }
    }

    /// [`caps`] of `i` where its sides stand.
    fn capped(i: &Inputs) -> [i64; 2] {
        caps(i, stands(i.centre, &i.numbers))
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
            left: [None; 2],
            numbers: both(bid, ask),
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
            left: [None; 2],
            numbers: both(bid, ask),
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
                behind: false,
            }),
            ..inputs(
                "59.34",
                side(1, 16, 10_000, usdc("50"), 16),
                side(1, 16, 10_000, sol("0.64"), 16),
            )
        };
        // The bid: 0.689 SOL of room at the far level's 59.26; the ask: 0.511
        // of room, half of 0.661.
        assert_eq!(capped(&i), [40_830_140, 330_500_000]);
        // Without balances: the band.
        let i = Inputs {
            balances: None,
            ..i
        };
        assert_eq!(capped(&i), [40_830_140, 511_000_000]);
        // What each side may still trade, where it is the least.
        for (left, least) in [
            ([Some(40_000_000), None], [40_000_000, 511_000_000]),
            ([None, Some(0)], [40_830_140, 0]),
            ([Some(i64::MAX); 2], [40_830_140, 511_000_000]),
        ] {
            assert_eq!(capped(&Inputs { left, ..i }), least, "{left:?}");
        }
        // The budget when it is the least.
        let small = Inputs {
            numbers: both(
                side(1, 16, 10_000, usdc("2.5"), 16),
                side(1, 16, 10_000, sol("0.05"), 16),
            ),
            ..i
        };
        assert_eq!(capped(&small), [2_500_000, 50_000_000]);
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
        assert_eq!(capped(&upper)[0], 0);
        let d = draw_ladder(&upper);
        assert!(d.quotes.iter().all(|q| q.side == ASK), "{d:?}");
        assert_eq!(d.quotes.len(), 4);
        let lower = at(band.lower(), bid);
        assert_eq!(capped(&lower)[1], 0);
        let d = draw_ladder(&lower);
        assert!(d.quotes.iter().all(|q| q.side == BID), "{d:?}");
        assert_eq!(d.quotes.len(), 4);
        let no_bid = at(band.target, side(1, 4, 10_000, usdc("4.8"), 0));
        assert_eq!(capped(&no_bid)[0], 0);
    }

    /// Inputs around 59.34, where the venue's minimum is 0.02 SOL at every
    /// level, on a band of ±0.5 SOL at 1 SOL with `room` SOL left before the
    /// edge `side` moves toward: that side's cap is `room` (a bid's at its
    /// far level's grid price).
    fn room_left(side: u8, room: &str, bid: Side, ask: Side) -> Inputs {
        let band = Band {
            target: sol("1"),
            half_width: sol("0.5"),
        };
        let inventory = if side == ASK {
            band.lower() + sol(room)
        } else {
            band.upper() - sol(room)
        };
        Inputs {
            inventory,
            band,
            ..inputs("59.34", bid, ask)
        }
    }

    /// The levels the `ladder` event of `d` names for its quotes.
    fn line_levels(d: &Drawing, numbers: &Numbers) -> Value {
        let line = ladder_line(
            0,
            d,
            numbers,
            Trigger::NothingRests,
            None,
            None,
            None,
            NO_ORDERS,
        );
        let quotes = line["quotes"].as_array().expect("quotes");
        Value::Array(quotes.iter().map(|q| q["level"].clone()).collect())
    }

    /// The ask on level `k` of `i` on `step`.
    fn ask_on(i: &Inputs, k: u32, step: i64, size: &str) -> Quote {
        Quote {
            side: ASK,
            price: ask_on_step(ladder::level_price(i.centre, ASK, k, step)),
            size: sol(size),
        }
    }

    /// Six asks on levels 3 to 8, flat, of 0.135 SOL, capped at 0.113: each
    /// of six shares, 0.018833, is under the minimum. Five asks of 0.0226,
    /// on levels 3, 4, 5, 6 and 8, none dropped.
    #[test]
    fn a_capped_side_whose_quotes_fall_under_the_minimum_is_drawn_at_a_count_it_funds() {
        let ask = side(3, 8, 10_000, sol("0.135"), 6);
        let i = room_left(ASK, "0.113", NONE, ask);
        let d = draw_ladder(&i);
        assert_eq!(d.budgets[1], sol("0.113"));
        let five: Vec<Quote> = [3, 4, 5, 6, 8]
            .into_iter()
            .map(|k| ask_on(&i, k, d.step, "0.0226"))
            .collect();
        assert_eq!(d.quotes, five);
        assert!(d.dropped.is_empty(), "{d:?}");
        assert_eq!(line_levels(&d, &i.numbers), json!([3, 4, 5, 6, 8]));
    }

    /// The bids of the same numbers, in USDC: 0.135 and 0.113 SOL at the far
    /// bid level's grid price. Six bids at the cap are each under the
    /// minimum; five are drawn, on levels 3, 4, 5, 6 and 8, as `ladder::draw`
    /// draws five at the cap, each of at least 0.02 SOL.
    #[test]
    fn a_capped_bid_side_is_drawn_at_a_count_it_funds_in_usdc() {
        let centre = px("59.34");
        let step = spot_price_step_raw(centre);
        let far = i128::from(bid_on_step(ladder::level_price(centre, BID, 8, step)));
        let usdc_at_far = |nano: i64| (i128::from(nano) * far / NOTIONAL_PER_USDC_RAW) as i64;
        let bid = side(3, 8, 10_000, usdc_at_far(sol("0.135")), 6);
        let i = room_left(BID, "0.113", bid, NONE);
        let cap = usdc_at_far(sol("0.113"));
        assert_eq!(capped(&i)[0], cap);
        let at_cap = |count: u32| {
            let capped = Side {
                budget: cap,
                count,
                ..bid
            };
            let v = ladder_venue(centre);
            ladder::draw(
                centre,
                capped,
                NONE,
                v,
                &spot_price_step_raw,
                &instr0_min_qty_raw,
            )
            .expect("drawn")
        };
        assert!(at_cap(6).quotes.is_empty());
        assert_eq!(at_cap(6).dropped.len(), 6);
        let five = at_cap(5);
        assert!(five.dropped.is_empty());
        let d = draw_ladder(&i);
        assert_eq!(d.quotes, five.quotes);
        assert!(d.dropped.is_empty(), "{d:?}");
        assert!(
            d.quotes
                .iter()
                .all(|q| q.side == BID && q.size >= sol("0.02")),
            "{d:?}"
        );
        assert_eq!(line_levels(&d, &i.numbers), json!([3, 4, 5, 6, 8]));
    }

    /// A cap of 0.02 SOL over six asks funds one: one ask, on `near`, of
    /// 0.02.
    #[test]
    fn a_cap_that_funds_one_quote_gives_one_quote_at_near() {
        let ask = side(3, 8, 10_000, sol("0.135"), 6);
        let i = room_left(ASK, "0.02", NONE, ask);
        let d = draw_ladder(&i);
        assert_eq!(d.quotes, [ask_on(&i, 3, d.step, "0.02")]);
        assert!(d.dropped.is_empty(), "{d:?}");
        assert_eq!(line_levels(&d, &i.numbers), json!([3]));
    }

    /// A cap of 0.019 SOL funds no ask: the asks drawn at one, of the whole
    /// cap, under the minimum; the bids as drawn with no ask side.
    #[test]
    fn a_cap_under_one_minimum_gives_no_quote_on_that_side_and_the_other_side_whole() {
        let bid = side(1, 3, 10_000, usdc("4.8"), 3);
        let ask = side(3, 8, 10_000, sol("0.135"), 6);
        let i = room_left(ASK, "0.019", bid, ask);
        let d = draw_ladder(&i);
        assert_eq!(d.budgets, [bid.budget, sol("0.019")]);
        let bids_alone = draw_ladder(&Inputs {
            numbers: both(bid, NONE),
            ..i
        });
        assert_eq!(bids_alone.quotes.len(), 3);
        assert_eq!(d.quotes, bids_alone.quotes);
        assert_eq!(d.dropped, [ask_on(&i, 3, d.step, "0.019")]);
    }

    /// Six asks of 0.06 SOL, each under the minimum: uncapped (a band
    /// wider than the budget, or room equal to it), the side is drawn at its
    /// count as `ladder::draw` draws it, every quote dropped.
    #[test]
    fn an_uncapped_side_whose_budget_does_not_fund_its_count_is_drawn_at_its_count() {
        let ask = side(3, 8, 10_000, sol("0.06"), 6);
        let drawn = ladder::draw(
            px("59.34"),
            NONE,
            ask,
            ladder_venue(px("59.34")),
            &spot_price_step_raw,
            &instr0_min_qty_raw,
        )
        .expect("drawn");
        assert!(drawn.quotes.is_empty());
        assert_eq!(drawn.dropped.len(), 6);
        for i in [
            inputs("59.34", NONE, ask),
            room_left(ASK, "0.06", NONE, ask),
        ] {
            let d = draw_ladder(&i);
            assert_eq!(d.budgets[1], ask.budget);
            assert!(d.quotes.is_empty(), "{d:?}");
            assert_eq!(d.dropped, drawn.dropped);
            let line = ladder_line(
                0,
                &d,
                &i.numbers,
                Trigger::NothingRests,
                None,
                None,
                None,
                NO_ORDERS,
            );
            let levels: Vec<Value> = line["dropped"]
                .as_array()
                .expect("dropped")
                .iter()
                .map(|q| q["level"].clone())
                .collect();
            assert_eq!(Value::Array(levels), json!([3, 4, 5, 6, 7, 8]));
        }
    }

    /// The asks of the live case tilted to `near`, 1.5 × the flat share
    /// there and 0.5 × at `far`: at six, five, four and three asks a share
    /// is under the minimum (at six: 0.016950, 0.013183, 0.009416); at two,
    /// none: 0.08475 on level 3 and 0.02825 on level 8.
    #[test]
    fn a_tilted_capped_side_is_drawn_at_the_largest_count_with_no_quote_dropped() {
        let ask = side(3, 8, 15_000, sol("0.135"), 6);
        let i = room_left(ASK, "0.113", NONE, ask);
        let d = draw_ladder(&i);
        assert_eq!(
            d.quotes,
            [
                ask_on(&i, 3, d.step, "0.08475"),
                ask_on(&i, 8, d.step, "0.02825")
            ]
        );
        assert!(d.dropped.is_empty(), "{d:?}");
        assert_eq!(line_levels(&d, &i.numbers), json!([3, 8]));
    }

    /// Four asks on levels 1, 4, 7 and 10, flat, of 0.1 SOL, capped at 0.07:
    /// three of 0.023333, on levels 1, 5 and 10. The `ladder` event names
    /// level 5, which four asks do not hold.
    #[test]
    fn the_ladder_line_names_each_quote_s_level_at_the_count_it_was_drawn_at() {
        let ask = side(1, 10, 10_000, sol("0.1"), 4);
        let i = room_left(ASK, "0.07", NONE, ask);
        let d = draw_ladder(&i);
        let three: Vec<Quote> = [1, 5, 10]
            .into_iter()
            .map(|k| ask_on(&i, k, d.step, "0.023333"))
            .collect();
        assert_eq!(d.quotes, three);
        assert_eq!(line_levels(&d, &i.numbers), json!([1, 5, 10]));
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
            behind: false,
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
    fn a_mark_is_the_sizes_of_the_nearest_orders_the_last_in_part() {
        let quote = |side, size| Quote {
            side,
            price: px("59.34"),
            size,
        };
        let d = Drawing {
            quotes: vec![
                quote(BID, 5),
                quote(ASK, 20_000_001),
                quote(ASK, 30_000_000),
                quote(ASK, 40_000_000),
            ],
            ..Drawing::default()
        };
        for (taken, bid, ask) in [
            (0, 0, 0),
            // Half of 5 and of 20 000 001, rounded down.
            (5_000, 2, 10_000_000),
            (10_000, 5, 20_000_001),
            (15_000, 5, 35_000_001),
            (30_000, 5, 90_000_001),
            // More orders than there are: all of them.
            (320_000, 5, 90_000_001),
        ] {
            assert_eq!(marks(&d.quotes, taken), [bid, ask], "{taken}");
        }
        assert_eq!(marks(&[], 10_000), [0, 0]);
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
        let numbers = both(bid, ask);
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
            left: [None; 2],
            numbers,
            ..inputs("55.002", bid, ask)
        });
        let line = ladder_line(
            5,
            &d,
            &numbers,
            Trigger::Centre,
            None,
            None,
            None,
            NO_ORDERS,
        );
        for key in ["moved", "taken", "mark"] {
            assert_eq!(line.get(key), Some(&Value::Null), "{key}");
        }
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
        for key in ["crossing", "too_far", "withheld"] {
            assert_eq!(line[key], json!([]), "{key}");
        }
        assert_eq!(line["at_limit"], json!({"bid": false, "ask": false}));
        assert_eq!(line["trigger"], "centre");
        assert_eq!(line["seq"], Value::Null);
        assert_eq!(
            (&line["ts"], &line["kind"], &line["centre"], &line["step"]),
            (&json!(5), &json!("ladder"), &json!(55.002), &json!(0.005))
        );
        assert_eq!(line["budget"], json!({"bid": 1.1, "ask": 0.06}));
        let since = Some(([-2, 0], [0, sol("0.015")]));
        let mark = Some([sol("0.020001"), sol("0.03")]);
        let line = ladder_line(
            5,
            &d,
            &numbers,
            Trigger::Numbers,
            Some(7),
            since,
            mark,
            NO_ORDERS,
        );
        assert_eq!(line["moved"], json!({"bid": -2, "ask": 0}));
        assert_eq!(line["taken"], json!({"bid": 0.0, "ask": 0.015}));
        assert_eq!(line["mark"], json!({"bid": 0.020001, "ask": 0.03}));
        assert_eq!(
            (&line["trigger"], &line["seq"]),
            (&json!("numbers"), &json!(7))
        );
    }

    /// `i` with `limit` on `side`, the venue's touch a step each side of the
    /// centre.
    fn limited(i: Inputs, side: u8, limit: &str) -> Inputs {
        let mut limits = [None; 2];
        limits[usize::from(side)] = Some(px(limit));
        Inputs {
            venue_bid: i.centre - 5_000_000,
            venue_ask: i.centre + 5_000_000,
            numbers: Numbers {
                limits,
                ..i.numbers
            },
            ..i
        }
    }

    fn prices(quotes: &[Quote], side: u8) -> Vec<i64> {
        let of = quotes.iter().filter(|q| q.side == side);
        of.map(|q| q.price).collect()
    }

    #[test]
    fn a_limit_moves_its_side_whole_and_the_other_not_at_all() {
        let bid = side(2, 6, 10_000, usdc("12"), 3);
        let ask = side(2, 6, 10_000, sol("0.2"), 3);
        let i = inputs("59.342", bid, ask);
        let free = draw_ladder(&i);
        let cents = |p: &[&str]| -> Vec<i64> { p.iter().map(|p| px(p)).collect() };
        assert_eq!(
            prices(&free.quotes, BID),
            cents(&["59.335", "59.325", "59.315"])
        );
        assert_eq!(
            prices(&free.quotes, ASK),
            cents(&["59.35", "59.36", "59.37"])
        );
        // Nearer than where the side stands, or there: nothing moves.
        for (k, limit) in [
            (BID, "59.40"),
            (BID, "59.335"),
            (ASK, "59.30"),
            (ASK, "59.35"),
        ] {
            let d = draw_ladder(&limited(i, k, limit));
            assert_eq!(
                (&d.quotes, d.stands),
                (&free.quotes, free.stands),
                "{k} {limit}"
            );
        }
        // Farther: its nearest quote is on the limit, moved farther to a step,
        // the others at the same distances, of the same budget.
        for (k, limit, at) in [
            (BID, "59.249", ["59.245", "59.235", "59.225"]),
            (ASK, "59.451", ["59.455", "59.465", "59.475"]),
        ] {
            let d = draw_ladder(&limited(i, k, limit));
            assert_eq!(prices(&d.quotes, k), cents(&at), "{k}");
            assert_eq!(prices(&d.quotes, 1 - k), prices(&free.quotes, 1 - k), "{k}");
            assert_eq!(d.budgets, free.budgets, "{k}");
            let held = d.stands.map(|s| s.expect("stands").at_limit);
            assert_eq!(held, [k == BID, k == ASK]);
            let line = ladder_line(
                0,
                &d,
                &i.numbers,
                Trigger::Centre,
                None,
                None,
                None,
                NO_ORDERS,
            );
            assert_eq!(line["at_limit"], json!({"bid": held[0], "ask": held[1]}));
            let levels = |side: u8| -> Vec<Value> {
                let word = ["bid", "ask"][usize::from(side)];
                let of = line["quotes"].as_array().expect("quotes").iter();
                of.filter(|q| q["side"] == word)
                    .map(|q| q["level"].clone())
                    .collect()
            };
            assert_eq!(
                (levels(BID), levels(ASK)),
                (
                    vec![2.into(), 4.into(), 6.into()],
                    vec![2.into(), 4.into(), 6.into()]
                )
            );
        }
    }

    /// 50 USDC ends a step of 0.002 and a minimum of 0.05 SOL: a side held
    /// past it is drawn on the steps, the minimum and the price of its limit.
    #[test]
    fn a_side_held_at_its_limit_has_the_venue_s_step_minimum_and_price_there() {
        let ask = side(1, 3, 10_000, sol("0.09"), 3);
        let d = draw_ladder(&limited(inputs("49.5", NONE, ask), ASK, "51"));
        assert_eq!(
            prices(&d.quotes, ASK),
            [px("51"), px("51.005"), px("51.01")]
        );
        let d = draw_ladder(&inputs("49.5", NONE, ask));
        assert!(d.quotes.is_empty() && d.dropped.len() == 3, "{d:?}");
        // A bid's budget buys more at a lower limit, and 1.5 USDC is no bid
        // of 0.05 SOL there.
        let bid = side(1, 3, 10_000, usdc("9"), 3);
        let i = limited(inputs("51", bid, NONE), BID, "49");
        assert_eq!(
            prices(&draw_ladder(&i).quotes, BID),
            [px("49"), px("48.998"), px("48.996")]
        );
        let one = usdc("1.5");
        assert!(funds_one(i.centre, &both(bid, NONE), 0, one));
        assert!(!funds_one(i.centre, &i.numbers, 0, one));
        // The band's room is priced at the far bid where it stands.
        let band = Band {
            target: sol("1"),
            half_width: sol("0.5"),
        };
        let edge = Inputs {
            band,
            inventory: band.upper() - sol("0.1"),
            ..i
        };
        assert_eq!(draw_ladder(&edge).budgets[0], 4_899_600);
    }

    #[test]
    fn a_quote_of_a_limited_side_more_than_8_percent_away_is_not_sent() {
        let bid = side(1, 3, 10_000, usdc("12"), 3);
        let ask = side(1, 3, 10_000, sol("0.2"), 3);
        let i = inputs("60", bid, ask);
        // 8% from 60: 55.2 and 64.8, each still in reach.
        for (k, limit, near, far) in [
            (BID, "55.205", vec!["55.205", "55.2"], vec!["55.195"]),
            (ASK, "64.795", vec!["64.795", "64.8"], vec!["64.805"]),
            (BID, "55.1", vec![], vec!["55.1", "55.095", "55.09"]),
            (ASK, "64.9", vec![], vec!["64.9", "64.905", "64.91"]),
        ] {
            let raw = |p: &[&str]| -> Vec<i64> { p.iter().map(|p| px(p)).collect() };
            let mut d = draw_ladder(&limited(i, k, limit));
            assert_eq!(prices(&d.quotes, k), raw(&near), "{k} {limit}");
            assert_eq!(prices(&d.too_far, k), raw(&far), "{k} {limit}");
            assert_eq!(prices(&d.quotes, 1 - k).len(), 3, "{k} {limit}");
            let mut whole = [false; 2];
            whole[usize::from(k)] = near.is_empty();
            assert_eq!(out_of_reach_whole(&d), whole, "{k} {limit}");
            // A side the gate withholds waits for no limit.
            let admit = Admit {
                bid: k != BID,
                ask: k != ASK,
            };
            withhold(&mut d, admit);
            assert!(d.too_far.is_empty() && d.withheld.len() == 3, "{k} {limit}");
            assert_eq!(out_of_reach_whole(&d), [false; 2], "{k} {limit}");
        }
        // Without a limit nothing is taken out.
        let wide = side(1, 1_200, 10_000, sol("0.2"), 2);
        let d = draw_ladder(&Inputs {
            venue_bid: px("59.995"),
            venue_ask: px("60.005"),
            ..inputs("60", NONE, wide)
        });
        assert_eq!(prices(&d.quotes, ASK), [px("60.005"), px("66")]);
    }
}
