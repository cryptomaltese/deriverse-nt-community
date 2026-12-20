//! A ladder drawn from numbers: a centre price and, per side, a near and a
//! far level, a tilt, a budget and a count give the quotes: levels counted on
//! one step, moved onto the venue's grid at their prices (a step function
//! given), each kept to the venue's minimum size at its price (a minimum
//! function given). Raw integer units: prices × `DF`, sizes in the asset's raw
//! unit, a bid's budget in the quote currency's raw unit and an ask's in the
//! asset's. Integer arithmetic only; it uses neither the adapter nor the
//! node. README, "Ladder".

/// The most quotes a ladder holds, both sides together (the venue's
/// instruction 88 takes up to 32).
pub const MAX_QUOTES: usize = 32;
/// The tilt of a flat ladder: a tilt is in units of 1/`TILT_FLAT` of the
/// flat size, 0 to 2·`TILT_FLAT`.
pub const TILT_FLAT: u32 = 10_000;
/// A quote's side: the venue's 0 for a bid, 1 for an ask.
pub const BID: u8 = 0;
pub const ASK: u8 = 1;

/// The price scale: a raw price is the price × `DF`.
const DF: i128 = 1_000_000_000;

/// One side of a ladder: `count` levels from `near` to `far` (levels
/// counted from the centre, 1 the nearest), sizes tilted by `tilt`, from
/// `budget` (raw: an ask's in asset units, a bid's in quote-currency units).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Side {
    pub near: u32,
    pub far: u32,
    pub tilt: u32,
    pub budget: i64,
    pub count: u32,
}

/// The instrument: its price step and size step, a minimum size (raw) every
/// quote keeps to beside the venue's at its price, and the decimals of its
/// asset and of its quote currency.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Venue {
    pub price_step: i64,
    pub size_step: i64,
    pub min_size: i64,
    pub asset_decs: u32,
    pub crncy_decs: u32,
}

/// One quote: `side` ([`BID`] or [`ASK`]), raw price and raw size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Quote {
    pub side: u8,
    pub price: i64,
    pub size: i64,
}

/// A level's price moved onto the venue's grid: from its price on the
/// ladder's step to its grid price.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Moved {
    pub side: u8,
    pub from: i64,
    pub to: i64,
}

/// A drawn ladder: the quotes, those under their minimum size, and the levels
/// moved onto the venue's grid, each bids then asks, nearest first.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Drawn {
    pub quotes: Vec<Quote>,
    pub dropped: Vec<Quote>,
    pub moved: Vec<Moved>,
}

/// Why no ladder is drawn.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrawError {
    /// The two counts' sum, above [`MAX_QUOTES`].
    TooManyQuotes(u32),
    /// A tilt above 2·[`TILT_FLAT`].
    Tilt(u32),
    /// A side with a count of at least 1 and `near` 0 or `far` < `near`.
    Levels { near: u32, far: u32 },
    /// A price step or a size step ≤ 0, or the venue's step ≤ 0 at a level's
    /// price.
    Step(i64),
    /// A level whose price, or grid price, is outside 1..=`i64::MAX`.
    NoPrice,
}

/// The ladder of `bid` and `ask` around `centre` on `venue`: per side, its
/// [`levels`], priced by [`level_price`] on the venue's price step, each
/// moved onto the venue's grid at its price (`step_at`: a bid's price floored
/// to a multiple of `step_at(price)`, an ask's raised) and reported in
/// `moved` when it moves; the levels that land on one grid price are one
/// quote of their summed [`shares`] (an ask's share is its size; a bid's size
/// is its share over its grid price). A size ≤ 0 is no quote; any other is
/// floored to a multiple of the size step, and is no quote when that leaves
/// 0; a size under its minimum, the larger of `venue.min_size` and
/// `min_at(price)` at its grid price, is dropped.
pub fn draw(
    centre: i64,
    bid: Side,
    ask: Side,
    venue: Venue,
    step_at: &dyn Fn(i64) -> i64,
    min_at: &dyn Fn(i64) -> i64,
) -> Result<Drawn, DrawError> {
    check_numbers(bid, ask)?;
    for step in [venue.price_step, venue.size_step] {
        if step <= 0 {
            return Err(DrawError::Step(step));
        }
    }
    let mut drawn = Drawn::default();
    for (side, s) in [(BID, bid), (ASK, ask)] {
        let at = levels(s.near, s.far, s.count);
        // Each grid price and the summed shares of its levels, nearest first.
        let mut grid: Vec<(i64, i64)> = Vec::new();
        for (level, share) in at.iter().zip(shares(s.budget, at.len(), s.tilt)) {
            let price = in_range(price_at(centre, side, *level, venue.price_step))?;
            let step = step_at(price);
            if step <= 0 {
                return Err(DrawError::Step(step));
            }
            let to = in_range(on_grid(side, price, step))?;
            if to != price {
                drawn.moved.push(Moved {
                    side,
                    from: price,
                    to,
                });
            }
            match grid.iter_mut().find(|(g, _)| *g == to) {
                Some((_, sum)) => *sum = sum.saturating_add(share),
                None => grid.push((to, share)),
            }
        }
        for (price, share) in grid {
            let size = if side == BID {
                bid_size(share, price, venue)
            } else {
                share
            };
            if size <= 0 {
                continue;
            }
            let size = size / venue.size_step * venue.size_step;
            if size == 0 {
                continue;
            }
            let quote = Quote { side, price, size };
            if size < venue.min_size.max(min_at(price)) {
                drawn.dropped.push(quote);
            } else {
                drawn.quotes.push(quote);
            }
        }
    }
    Ok(drawn)
}

/// The refusals of [`draw`] that need no price, in its order: the two
/// counts' sum above [`MAX_QUOTES`], then per side, the bid's before the
/// ask's, a tilt above 2·[`TILT_FLAT`], then a count of at least 1 with
/// `near` 0 or `far` < `near`.
pub fn check_numbers(bid: Side, ask: Side) -> Result<(), DrawError> {
    let total = bid.count.saturating_add(ask.count);
    if total > MAX_QUOTES as u32 {
        return Err(DrawError::TooManyQuotes(total));
    }
    for s in [bid, ask] {
        if s.tilt > 2 * TILT_FLAT {
            return Err(DrawError::Tilt(s.tilt));
        }
        if s.count >= 1 && (s.near == 0 || s.far < s.near) {
            return Err(DrawError::Levels {
                near: s.near,
                far: s.far,
            });
        }
    }
    Ok(())
}

/// `count` levels equally spaced from `near` to `far`: none for a count of
/// 0, `[near]` for 1, else `near + ⌊(far − near)·j/(count − 1)⌋` for j = 0
/// to count − 1, equal neighbours merged; nearest first.
#[must_use]
pub fn levels(near: u32, far: u32, count: u32) -> Vec<u32> {
    if count == 1 {
        return vec![near];
    }
    let (near_w, span, gaps) = (
        i128::from(near),
        i128::from(far) - i128::from(near),
        i128::from(count) - 1,
    );
    let mut out: Vec<u32> = Vec::new();
    for j in 0..i128::from(count) {
        let level = u32::try_from(near_w + (span * j).div_euclid(gaps))
            .expect("a level lies between near and far");
        if out.last() != Some(&level) {
            out.push(level);
        }
    }
    out
}

/// The price of level `level` of `side` around `centre` on a grid of `step`
/// (> 0): a bid's `(⌈centre/step⌉ − level)·step`, an ask's
/// `(⌊centre/step⌋ + level)·step` (level 1 is the nearest step price
/// strictly beyond the centre), held to `i64`'s bounds.
#[must_use]
pub fn level_price(centre: i64, side: u8, level: u32, step: i64) -> i64 {
    saturate(price_at(centre, side, level, step))
}

/// `budget` shared over `n` levels, nearest first: `[budget]` for one,
/// else share i = `⌊budget·(tilt·(n−1) + (2·TILT_FLAT − 2·tilt)·i) /
/// (TILT_FLAT·n·(n−1))⌋`, the flat share × `tilt`/`TILT_FLAT` at the nearest
/// and × (2 − `tilt`/`TILT_FLAT`) at the farthest, linear between. For a
/// budget ≥ 0 and a tilt ≤ 2·`TILT_FLAT`, each share is ≥ 0 and their sum
/// is at most the budget and more than the budget − `n`.
#[must_use]
pub fn shares(budget: i64, n: usize, tilt: u32) -> Vec<i64> {
    if n == 1 {
        return vec![budget];
    }
    let (budget, n, tilt, flat) = (
        i128::from(budget),
        n as i128,
        i128::from(tilt),
        i128::from(TILT_FLAT),
    );
    let den = flat * n * (n - 1);
    (0..n)
        .map(|i| saturate((budget * (tilt * (n - 1) + (2 * flat - 2 * tilt) * i)).div_euclid(den)))
        .collect()
}

/// [`level_price`] before it is held to `i64`.
fn price_at(centre: i64, side: u8, level: u32, step: i64) -> i128 {
    let (c, s, k) = (i128::from(centre), i128::from(step), i128::from(level));
    if side == BID {
        (-(-c).div_euclid(s) - k) * s
    } else {
        (c.div_euclid(s) + k) * s
    }
}

/// `price` on the venue's grid of `step` (> 0) at it: a bid's floored to a
/// multiple of `step`, an ask's raised to one (the adapter's `bid_on_step`
/// and the crate's `price::ask_on_step`, on `step`).
fn on_grid(side: u8, price: i64, step: i64) -> i128 {
    let (p, s) = (i128::from(price), i128::from(step));
    if side == BID {
        p / s * s
    } else {
        let floor = p.div_euclid(s) * s;
        if floor == p {
            p
        } else {
            floor + s
        }
    }
}

/// `price` when it is in 1..=`i64::MAX`, else `NoPrice`.
fn in_range(price: i128) -> Result<i64, DrawError> {
    i64::try_from(price)
        .ok()
        .filter(|p| *p > 0)
        .ok_or(DrawError::NoPrice)
}

/// A bid's size for `share` (quote-currency units) at `price` (> 0):
/// `⌊share·10^asset_decs·DF / (price·10^crncy_decs)⌋`, held to `i64`.
fn bid_size(share: i64, price: i64, venue: Venue) -> i64 {
    let num = i128::from(share)
        .saturating_mul(10_i128.saturating_pow(venue.asset_decs))
        .saturating_mul(DF);
    let den = i128::from(price).saturating_mul(10_i128.saturating_pow(venue.crncy_decs));
    saturate(num.div_euclid(den))
}

/// `x` held to `i64`'s bounds.
fn saturate(x: i128) -> i64 {
    x.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
}

#[cfg(test)]
mod tests {
    use deriverse_nt::common::resting::instr0_min_qty_raw;

    use super::*;

    /// The price step of WSOL-USDC between 50 and 100 USDC.
    const STEP: i64 = 5_000_000;
    /// 0.02 SOL.
    const MIN: i64 = 20_000_000;
    /// A side with no quote.
    const NONE: Side = Side {
        near: 1,
        far: 1,
        tilt: TILT_FLAT,
        budget: 0,
        count: 0,
    };

    fn side(near: u32, far: u32, tilt: u32, budget: i64, count: u32) -> Side {
        Side {
            near,
            far,
            tilt,
            budget,
            count,
        }
    }

    /// WSOL-USDC: 9 and 6 decimals.
    fn venue(min_size: i64, size_step: i64) -> Venue {
        Venue {
            price_step: STEP,
            size_step,
            min_size,
            asset_decs: 9,
            crncy_decs: 6,
        }
    }

    fn quote(side: u8, price: i64, size: i64) -> Quote {
        Quote { side, price, size }
    }

    fn moved(side: u8, from: i64, to: i64) -> Moved {
        Moved { side, from, to }
    }

    /// [`draw`] with the venue's step at every price the ladder's own step:
    /// every level is on the grid and none moves; the venue's minimum of
    /// WSOL-USDC.
    fn on_one_step(centre: i64, bid: Side, ask: Side, venue: Venue) -> Result<Drawn, DrawError> {
        draw(
            centre,
            bid,
            ask,
            venue,
            &|_| venue.price_step,
            &instr0_min_qty_raw,
        )
    }

    /// The venue's step at a price in three bands: 0.002 up to 50, 0.005 up
    /// to 100, 0.01 above. Each bound is a multiple of the steps on both its
    /// sides.
    fn bands(price: i64) -> i64 {
        if price <= 50_000_000_000 {
            2_000_000
        } else if price <= 100_000_000_000 {
            5_000_000
        } else {
            10_000_000
        }
    }

    #[test]
    fn level_1_is_the_nearest_step_price_strictly_beyond_the_centre() {
        // Off the step.
        assert_eq!(level_price(55_002_000_000, BID, 1, STEP), 55_000_000_000);
        assert_eq!(level_price(55_002_000_000, ASK, 1, STEP), 55_005_000_000);
        // On the step: the centre is no level.
        assert_eq!(level_price(55_000_000_000, BID, 1, STEP), 54_995_000_000);
        assert_eq!(level_price(55_000_000_000, ASK, 1, STEP), 55_005_000_000);
        // Level k is k − 1 steps beyond level 1.
        assert_eq!(level_price(55_002_000_000, BID, 3, STEP), 54_990_000_000);
        assert_eq!(level_price(55_002_000_000, ASK, 3, STEP), 55_015_000_000);
    }

    #[test]
    fn a_count_equal_to_the_span_is_every_step() {
        assert_eq!(levels(1, 16, 16), (1..=16).collect::<Vec<u32>>());
    }

    #[test]
    fn levels_are_equally_spaced_and_merged() {
        assert_eq!(levels(2, 8, 4), [2, 4, 6, 8]);
        assert_eq!(levels(1, 3, 5), [1, 2, 3]);
        assert_eq!(levels(7, 9, 1), [7]);
        assert_eq!(levels(5, 5, 3), [5]);
        assert_eq!(levels(1, 16, 0), Vec::<u32>::new());
    }

    #[test]
    fn shares_sum_to_at_most_the_budget() {
        for budget in [1, 7, 320_000_000, 999_999_937] {
            for n in 1..=32 {
                for tilt in [0, 5_000, 10_000, 15_000, 20_000] {
                    let s = shares(budget, n, tilt);
                    let sum: i64 = s.iter().sum();
                    let at = format!("budget {budget}, n {n}, tilt {tilt}: {s:?}");
                    assert_eq!(s.len(), n, "{at}");
                    assert!(s.iter().all(|x| *x >= 0), "{at}");
                    assert!(sum <= budget, "{at}");
                    assert!(budget - sum < n as i64, "{at}");
                }
            }
        }
    }

    #[test]
    fn the_tilt_is_linear_from_near_to_far() {
        assert_eq!(
            shares(1_000_000_000, 5, 5_000),
            [
                100_000_000,
                150_000_000,
                200_000_000,
                250_000_000,
                300_000_000
            ]
        );
        assert_eq!(shares(1_000_000_000, 5, 10_000), [200_000_000; 5]);
    }

    #[test]
    fn the_weights_follow_the_linear_formula() {
        assert_eq!(
            shares(1_000_000_000, 4, 15_000),
            [375_000_000, 291_666_666, 208_333_333, 125_000_000]
        );
    }

    #[test]
    fn a_bid_s_size_is_its_share_over_its_own_price() {
        // 17.5 USDC at 53.9: 0.324675324 SOL. Bid level 1 of 53.902 is 53.9.
        let drawn = on_one_step(
            53_902_000_000,
            side(1, 1, TILT_FLAT, 17_500_000, 1),
            NONE,
            venue(MIN, 1),
        );
        assert_eq!(
            drawn,
            Ok(Drawn {
                quotes: vec![quote(BID, 53_900_000_000, 324_675_324)],
                dropped: vec![],
                moved: vec![],
            })
        );
    }

    #[test]
    fn a_quote_under_the_minimum_is_dropped_and_the_others_keep_their_sizes() {
        // Shares 0, 16_666_666, 33_333_333, 50_000_000 at levels 1 to 4.
        let drawn = on_one_step(
            55_000_000_000,
            NONE,
            side(1, 4, 0, 100_000_000, 4),
            venue(MIN, 1),
        );
        assert_eq!(
            drawn,
            Ok(Drawn {
                quotes: vec![
                    quote(ASK, 55_015_000_000, 33_333_333),
                    quote(ASK, 55_020_000_000, 50_000_000),
                ],
                dropped: vec![quote(ASK, 55_010_000_000, 16_666_666)],
                moved: vec![],
            })
        );
    }

    /// A quote's minimum is the larger of `min_size` and the venue's at its
    /// grid price: 0.05 up to 50, 0.02 above. Ask level 1 of 49.997 is
    /// 50.000, of 50.002 is 50.005, of 49.897 is 49.900.
    #[test]
    fn a_quote_s_minimum_is_the_larger_of_min_size_and_the_venue_s_at_its_price() {
        let one = |centre: i64, size: i64, min_size: i64| {
            let d = on_one_step(
                centre,
                NONE,
                side(1, 1, TILT_FLAT, size, 1),
                venue(min_size, 1),
            )
            .expect("drawn");
            (d.quotes, d.dropped)
        };
        let five = 50_000_000;
        assert_eq!(
            one(49_997_000_000, MIN, MIN),
            (vec![], vec![quote(ASK, 50_000_000_000, MIN)])
        );
        assert_eq!(
            one(49_997_000_000, five, MIN),
            (vec![quote(ASK, 50_000_000_000, five)], vec![])
        );
        assert_eq!(
            one(50_002_000_000, MIN, MIN),
            (vec![quote(ASK, 50_005_000_000, MIN)], vec![])
        );
        assert_eq!(
            one(49_897_000_000, five, MIN),
            (vec![quote(ASK, 49_900_000_000, five)], vec![])
        );
        // `min_size` above the venue's, and under it.
        assert_eq!(
            one(50_002_000_000, MIN, 30_000_000),
            (vec![], vec![quote(ASK, 50_005_000_000, MIN)])
        );
        assert_eq!(
            one(49_997_000_000, MIN, 10_000_000),
            (vec![], vec![quote(ASK, 50_000_000_000, MIN)])
        );
    }

    #[test]
    fn sizes_are_multiples_of_the_size_step() {
        let drawn = on_one_step(
            55_000_000_000,
            NONE,
            side(1, 4, 0, 100_000_000, 4),
            venue(MIN, 1_000_000),
        );
        assert_eq!(
            drawn,
            Ok(Drawn {
                quotes: vec![
                    quote(ASK, 55_015_000_000, 33_000_000),
                    quote(ASK, 55_020_000_000, 50_000_000),
                ],
                dropped: vec![quote(ASK, 55_010_000_000, 16_000_000)],
                moved: vec![],
            })
        );
        // A bid's size too: 17.5 USDC at 53.9 is 0.324675324 SOL, 0.324675 at
        // a step of 0.000001.
        let drawn = on_one_step(
            53_902_000_000,
            side(1, 1, TILT_FLAT, 17_500_000, 1),
            NONE,
            venue(MIN, 1_000),
        );
        assert_eq!(
            drawn.map(|d| d.quotes),
            Ok(vec![quote(BID, 53_900_000_000, 324_675_000)])
        );
    }

    #[test]
    fn the_sides_never_cross_and_never_exceed_32() {
        assert_eq!(
            on_one_step(
                55_000_000_000,
                side(1, 16, TILT_FLAT, 40_000_000, 16),
                side(1, 17, TILT_FLAT, 340_000_000, 17),
                venue(MIN, 1),
            ),
            Err(DrawError::TooManyQuotes(33))
        );
        // On the step and off it.
        for centre in [55_000_000_000, 55_002_000_000, 55_004_999_999] {
            let drawn = on_one_step(
                centre,
                side(1, 16, TILT_FLAT, 40_000_000, 16),
                side(1, 16, TILT_FLAT, 320_000_000, 16),
                venue(MIN, 1),
            )
            .expect("drawn");
            assert_eq!(drawn.quotes.len(), 32, "{centre}");
            assert!(drawn.dropped.is_empty(), "{centre}");
            let (bids, asks) = drawn.quotes.split_at(16);
            assert!(bids.iter().all(|q| q.side == BID), "{centre}");
            assert!(asks.iter().all(|q| q.side == ASK), "{centre}");
            // Nearest first.
            assert!(bids.windows(2).all(|w| w[0].price > w[1].price), "{centre}");
            assert!(asks.windows(2).all(|w| w[0].price < w[1].price), "{centre}");
            assert!(bids[0].price < centre && centre < asks[0].price, "{centre}");
            assert!(bids[0].price < asks[0].price, "{centre}");
        }
    }

    #[test]
    fn invalid_sides_are_errors() {
        let v = venue(MIN, 1);
        let c = 55_000_000_000;
        let ok = side(1, 4, TILT_FLAT, 100_000_000, 4);
        assert_eq!(
            on_one_step(c, side(1, 4, 20_001, 1, 4), NONE, v),
            Err(DrawError::Tilt(20_001))
        );
        assert_eq!(
            on_one_step(c, NONE, side(1, 4, 20_001, 1, 4), v),
            Err(DrawError::Tilt(20_001))
        );
        assert!(on_one_step(c, side(1, 4, 20_000, 1, 4), NONE, v).is_ok());
        assert_eq!(
            on_one_step(c, side(0, 4, TILT_FLAT, 1, 4), NONE, v),
            Err(DrawError::Levels { near: 0, far: 4 })
        );
        assert_eq!(
            on_one_step(c, NONE, side(5, 4, TILT_FLAT, 1, 1), v),
            Err(DrawError::Levels { near: 5, far: 4 })
        );
        // A side with no quote has no level to check.
        assert!(on_one_step(c, side(0, 0, TILT_FLAT, 0, 0), ok, v).is_ok());
        assert_eq!(
            on_one_step(c, ok, ok, Venue { price_step: 0, ..v }),
            Err(DrawError::Step(0))
        );
        assert_eq!(
            on_one_step(c, ok, ok, Venue { size_step: -1, ..v }),
            Err(DrawError::Step(-1))
        );
        // 0.01 on a step of 0.005: bid level 1 is 0.005, level 2 is 0, level
        // 3 is below it.
        assert!(on_one_step(10_000_000, side(1, 1, TILT_FLAT, 1, 1), NONE, v).is_ok());
        assert_eq!(
            on_one_step(10_000_000, side(1, 2, TILT_FLAT, 1, 2), NONE, v),
            Err(DrawError::NoPrice)
        );
        assert_eq!(
            on_one_step(10_000_000, side(3, 3, TILT_FLAT, 1, 1), NONE, v),
            Err(DrawError::NoPrice)
        );
        // An ask past the largest price.
        assert_eq!(
            on_one_step(
                c,
                NONE,
                side(u32::MAX, u32::MAX, TILT_FLAT, 1, 1),
                Venue {
                    price_step: i64::MAX / 4,
                    ..v
                }
            ),
            Err(DrawError::NoPrice)
        );
    }

    /// The count, then per side, the bid's before the ask's, its tilt then
    /// its levels, then the steps.
    #[test]
    fn the_refusals_run_per_side_bid_then_ask_tilt_then_levels() {
        let v = venue(MIN, 1);
        let c = 55_000_000_000;
        let ok = side(1, 4, TILT_FLAT, 1, 4);
        assert_eq!(
            on_one_step(c, side(0, 29, 20_001, 1, 29), ok, v),
            Err(DrawError::TooManyQuotes(33))
        );
        // The bid's levels before the ask's tilt.
        assert_eq!(
            on_one_step(c, side(0, 4, TILT_FLAT, 1, 4), side(1, 4, 20_001, 1, 4), v),
            Err(DrawError::Levels { near: 0, far: 4 })
        );
        // The bid's tilt before the ask's levels.
        assert_eq!(
            on_one_step(c, side(1, 4, 20_001, 1, 4), side(0, 4, TILT_FLAT, 1, 4), v),
            Err(DrawError::Tilt(20_001))
        );
        // A side's tilt before its levels.
        assert_eq!(
            on_one_step(c, NONE, side(0, 4, 20_001, 1, 4), v),
            Err(DrawError::Tilt(20_001))
        );
        // Levels before steps.
        assert_eq!(
            on_one_step(
                c,
                ok,
                side(5, 4, TILT_FLAT, 1, 1),
                Venue { size_step: 0, ..v }
            ),
            Err(DrawError::Levels { near: 5, far: 4 })
        );
    }

    /// [`check_numbers`] refuses what [`draw`] refuses before it prices a
    /// level, with the same error, and accepts what it draws.
    #[test]
    fn check_numbers_refuses_what_draw_refuses_first() {
        let bid = side(1, 16, 5_000, 37_970_000, 8);
        let ask = side(1, 16, 15_000, 640_000_000, 8);
        let refused = [
            (side(1, 16, 5_000, 1, 17), side(1, 16, 5_000, 1, 16)),
            (side(1, 16, 20_001, 1, 8), ask),
            (bid, side(1, 16, 20_001, 1, 8)),
            (side(0, 16, 5_000, 1, 1), ask),
            (bid, side(3, 2, 5_000, 1, 2)),
        ];
        let drawn = |b: Side, a: Side| {
            draw(55_002_000_000, b, a, venue(MIN, 1_000), &|_| STEP, &|_| MIN).map(|_| ())
        };
        for (b, a) in refused {
            assert!(check_numbers(b, a).is_err(), "{b:?} {a:?}");
            assert_eq!(check_numbers(b, a), drawn(b, a), "{b:?} {a:?}");
        }
        for (b, a) in [(bid, ask), (side(0, 0, TILT_FLAT, 0, 0), ask)] {
            assert_eq!(check_numbers(b, a), Ok(()), "{b:?} {a:?}");
            assert_eq!(drawn(b, a), Ok(()), "{b:?} {a:?}");
        }
    }

    /// A budget of `i64::MIN`: every size is ≤ 0 before its floor to the size
    /// step.
    #[test]
    fn a_negative_budget_draws_no_quote() {
        let negative = side(1, 1, TILT_FLAT, i64::MIN, 1);
        let v = venue(MIN, 1_000);
        assert_eq!(
            on_one_step(55_000_000_000, NONE, negative, v),
            Ok(Drawn::default())
        );
        assert_eq!(
            on_one_step(55_000_000_000, negative, NONE, v),
            Ok(Drawn::default())
        );
    }

    /// Around 49.99 on a step of 0.002: ask levels 6 to 9 (50.002 to 50.008)
    /// are raised onto the step 0.005 above 50; levels 6 and 7 land on
    /// 50.005, levels 8 to 10 on 50.010, each group one quote of its summed
    /// shares; each level's share is 0.05, the venue's minimum up to 50. Around 50.01 on a step of 0.001: bid levels 1 and 2 (50.009,
    /// 50.008) are floored onto 50.005, one bid of their summed 2.2 USDC over
    /// 50.005.
    #[test]
    fn levels_that_land_on_one_grid_price_are_one_quote() {
        let v = Venue {
            price_step: 2_000_000,
            ..venue(MIN, 1)
        };
        let ask = side(1, 10, TILT_FLAT, 500_000_000, 10);
        assert_eq!(
            draw(49_990_000_000, NONE, ask, v, &bands, &instr0_min_qty_raw),
            Ok(Drawn {
                quotes: vec![
                    quote(ASK, 49_992_000_000, 50_000_000),
                    quote(ASK, 49_994_000_000, 50_000_000),
                    quote(ASK, 49_996_000_000, 50_000_000),
                    quote(ASK, 49_998_000_000, 50_000_000),
                    quote(ASK, 50_000_000_000, 50_000_000),
                    quote(ASK, 50_005_000_000, 100_000_000),
                    quote(ASK, 50_010_000_000, 150_000_000),
                ],
                dropped: vec![],
                moved: vec![
                    moved(ASK, 50_002_000_000, 50_005_000_000),
                    moved(ASK, 50_004_000_000, 50_005_000_000),
                    moved(ASK, 50_006_000_000, 50_010_000_000),
                    moved(ASK, 50_008_000_000, 50_010_000_000),
                ],
            })
        );
        let v = Venue {
            price_step: 1_000_000,
            ..venue(MIN, 1)
        };
        let bid = side(1, 2, TILT_FLAT, 2_200_000, 2);
        assert_eq!(
            draw(50_010_000_000, bid, NONE, v, &bands, &instr0_min_qty_raw),
            Ok(Drawn {
                quotes: vec![quote(BID, 50_005_000_000, 43_995_600)],
                dropped: vec![],
                moved: vec![
                    moved(BID, 50_009_000_000, 50_005_000_000),
                    moved(BID, 50_008_000_000, 50_005_000_000),
                ],
            })
        );
    }

    /// On a grid of three bands, around centres on, near and between its
    /// bounds, on ladder steps finer and coarser than the grid: every price
    /// is a multiple of the venue's step at it, every bid below the centre
    /// and every ask above it, at most 32 quotes, an ask side's sizes within
    /// its budget and a bid side's sizes × prices within its budget.
    #[test]
    fn every_drawn_price_is_on_the_venue_s_grid_at_it() {
        let mut moves = 0;
        for centre in [
            49_900_000_000,
            49_990_000_000,
            50_000_000_000,
            50_010_000_000,
            99_970_000_000,
            100_000_000_000,
            100_030_000_000,
        ] {
            for price_step in [1_000_000, 2_000_000, 5_000_000, 10_000_000] {
                for tilt in [0, TILT_FLAT, 2 * TILT_FLAT] {
                    let bid = side(1, 40, tilt, 40_000_000, 16);
                    let ask = side(1, 40, tilt, 640_000_000, 16);
                    let v = Venue {
                        price_step,
                        ..venue(MIN, 1_000)
                    };
                    let at = format!("centre {centre}, step {price_step}, tilt {tilt}");
                    let drawn = draw(centre, bid, ask, v, &bands, &instr0_min_qty_raw).expect(&at);
                    assert!(drawn.quotes.len() <= MAX_QUOTES, "{at}");
                    let all: Vec<&Quote> = drawn.quotes.iter().chain(&drawn.dropped).collect();
                    for q in &all {
                        assert_eq!(q.price % bands(q.price), 0, "{at}: {q:?}");
                        if q.side == BID {
                            assert!(q.price < centre, "{at}: {q:?}");
                        } else {
                            assert!(q.price > centre, "{at}: {q:?}");
                        }
                    }
                    let asks: i64 = all.iter().filter(|q| q.side == ASK).map(|q| q.size).sum();
                    assert!(asks <= ask.budget, "{at}");
                    // A bid's size × its price is in raw quote-currency units
                    // × 10^(9 − 6)·DF.
                    let bids: i128 = all
                        .iter()
                        .filter(|q| q.side == BID)
                        .map(|q| i128::from(q.size) * i128::from(q.price))
                        .sum();
                    assert!(bids <= i128::from(bid.budget) * 1_000 * DF, "{at}");
                    for m in &drawn.moved {
                        assert_ne!(m.from, m.to, "{at}: {m:?}");
                        assert_eq!(m.to % bands(m.from), 0, "{at}: {m:?}");
                    }
                    moves += drawn.moved.len();
                }
            }
        }
        assert!(moves > 0);
    }

    /// The venue's step at a level's price ≤ 0 is `Step`; a grid price
    /// outside 1..=`i64::MAX` is `NoPrice`.
    #[test]
    fn the_venue_s_step_and_the_grid_price_are_checked() {
        let ok = side(1, 4, TILT_FLAT, 100_000_000, 4);
        let v = venue(MIN, 1);
        let min = &instr0_min_qty_raw;
        assert_eq!(
            draw(55_000_000_000, ok, NONE, v, &|_| 0, min),
            Err(DrawError::Step(0))
        );
        assert_eq!(
            draw(55_000_000_000, NONE, ok, v, &|_| -5, min),
            Err(DrawError::Step(-5))
        );
        // On a step of 1: bid level 1 of 3 is 2, floored to 0 on a step of 5.
        let one = Venue { price_step: 1, ..v };
        let first = side(1, 1, TILT_FLAT, 1, 1);
        assert_eq!(
            draw(3, first, NONE, one, &|_| 5, min),
            Err(DrawError::NoPrice)
        );
        // Ask level 1 of i64::MAX − 2 is i64::MAX − 1, raised past i64::MAX
        // on a step of 4.
        assert_eq!(
            draw(i64::MAX - 2, NONE, first, one, &|_| 4, min),
            Err(DrawError::NoPrice)
        );
    }
}
