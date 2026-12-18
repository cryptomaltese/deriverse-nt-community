//! What the two attended resting-order runs share, `drv-exec-live` and the
//! `drv-node` example, each with a `rest-cancel` and a `rest-touch` command:
//! the venue's spot price step, the bid each sends, and the bounds of their
//! flags.

use nautilus_model::enums::OrderSide;

/// `rest-cancel`: how far under the best bid the order rests, in bps, when
/// `--below-bps` is not given.
pub const REST_BELOW_BPS: u32 = 500;
/// The least `--below-bps` takes: the order is to rest and not trade, and a
/// bid a few bps under the touch is a step or two from a taker.
pub const REST_BELOW_BPS_MIN: u32 = 200;
/// The most it takes: the venue refuses a limit price outside its band of
/// 9.375 % of a reference that is the mid or an average (spec §1.4, error
/// 131; which, §7), so one that can sit above the best bid. 800 leaves it
/// 1.375 % of room.
pub const REST_BELOW_BPS_MAX: u32 = 800;
/// `rest-touch`: seconds a maker fill is waited for when `--wait-secs` is
/// not given, and the most it takes.
pub const TOUCH_WAIT_SECS: u64 = 120;
pub const TOUCH_WAIT_SECS_MAX: u64 = 3_600;

/// The venue's spot price step at `price_raw`, raw (kit `engine/utils.ts`
/// `getSpotPriceStep`, for an instrument without the `SimilarAssets` flag):
/// a 1-2-5 ladder. A price up to 0.00002 steps by 1e-9; each bound of 2, 5,
/// 10 × the one before takes the next step of 1, 2, 5 ×, up to a step of
/// 200 at 5 000 000; past it the step is 500.
#[must_use]
pub fn spot_price_step_raw(price_raw: i64) -> i64 {
    const MANTISSA: [i64; 3] = [1, 2, 5];
    let rung = |k: u32| MANTISSA[(k % 3) as usize] * 10_i64.pow(k / 3);
    (0..35)
        .find(|k| price_raw <= 10_000 * rung(k + 1))
        .map_or(rung(35), rung)
}

/// The venue's minimum quantity of an order on instrument 0 (WSOL/USDC) at
/// `price_raw`, raw: 0.05 at a price of 50 USDC or less, 0.02 above it. An
/// order under it fails `InvalidQuantity` (130), and a mass replace holding
/// one fails whole. Measured on mainnet by unsigned simulation on 2026-12-16:
/// 0.05 at 49.900 and at 50.000, 0.02 at 50.005. The minimum at 20 USDC or
/// less and above 100 USDC is not measured.
#[must_use]
pub fn instr0_min_qty_raw(price_raw: i64) -> i64 {
    if price_raw <= 50_000_000_000 {
        50_000_000
    } else {
        20_000_000
    }
}

/// The price a bid sent at `price_raw` rests at: floored to its step (spec
/// §1.4).
#[must_use]
pub fn bid_on_step(price_raw: i64) -> i64 {
    let step = spot_price_step_raw(price_raw);
    price_raw / step * step
}

/// The price an ask sent at `price_raw` rests at: raised to its step (spec
/// §1.4).
#[must_use]
pub fn ask_on_step(price_raw: i64) -> i64 {
    let step = spot_price_step_raw(price_raw);
    let floor = price_raw.div_euclid(step) * step;
    if floor == price_raw {
        price_raw
    } else {
        floor.saturating_add(step)
    }
}

/// The venue's minimum quantity of an instrument-0 order sent on `side` at
/// `price_raw`, raw: [`instr0_min_qty_raw`] at the price the venue places it
/// at, a bid's floored to its step and an ask's raised to it (spec §1.4).
/// Whether the venue checks the minimum before or after it moves the price
/// is not known.
#[must_use]
pub fn instr0_min_qty_on_step_raw(side: OrderSide, price_raw: i64) -> i64 {
    // A BUY's floored price is never above its raw one: this minimum holds whichever is checked.
    instr0_min_qty_raw(match side {
        OrderSide::Buy => bid_on_step(price_raw),
        OrderSide::Sell => ask_on_step(price_raw),
    })
}

/// The bid a resting run sends, raw: `below_bps` under `best_bid_raw`,
/// floored to the venue's price step; 0 when nothing is left of the bid.
#[must_use]
pub fn bid_below_raw(best_bid_raw: i64, below_bps: u32) -> i64 {
    let kept = i128::from(10_000_u32.saturating_sub(below_bps));
    let lowered = i64::try_from(i128::from(best_bid_raw) * kept / 10_000).unwrap_or(0);
    bid_on_step(lowered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_price_step_is_the_kit_s_ladder_and_a_bid_floors_to_it() {
        // (price, step), raw `DF` units: a bound belongs to the step below.
        for (price, step) in [
            (1, 1),
            (20_000, 1),
            (20_001, 2),
            (50_000, 2),
            (100_000, 5),
            (1_000_000_000, 50_000),
            (20_000_000_000, 1_000_000),
            (50_000_000_000, 2_000_000),
            (76_717_442_637, 5_000_000),
            (100_000_000_000, 5_000_000),
            (100_000_000_001, 10_000_000),
            (200_000_000_000, 10_000_000),
            (5_000_000_000_000_000, 200_000_000_000),
            (5_000_000_000_000_001, 500_000_000_000),
            (i64::MAX, 500_000_000_000),
        ] {
            assert_eq!(spot_price_step_raw(price), step, "{price}");
        }
        // Spec §1.4: on instrument 0 a bid at 100.123456789 is placed at 100.12.
        assert_eq!(bid_on_step(100_123_456_789), 100_120_000_000);
        assert_eq!(bid_on_step(76_717_442_637), 76_715_000_000);
        assert_eq!(bid_on_step(76_715_000_000), 76_715_000_000);
    }

    #[test]
    fn the_minimum_quantity_of_instrument_0_is_0_05_up_to_50_and_0_02_above() {
        for (price, min) in [
            (49_900_000_000, 50_000_000),
            (50_000_000_000, 50_000_000),
            (50_005_000_000, 20_000_000),
            (53_715_000_000, 20_000_000),
        ] {
            assert_eq!(instr0_min_qty_raw(price), min, "{price}");
        }
    }

    /// An order's minimum is the venue's at the price it is placed at: a
    /// bid's floored to its step, an ask's raised to it.
    #[test]
    fn an_order_s_minimum_is_the_venue_s_at_its_price_on_the_step() {
        for (side, price, min) in [
            // 52.633 × 0.95 is 50.00135: a bid placed at 50.000.
            (OrderSide::Buy, 50_001_350_000, 50_000_000),
            (OrderSide::Buy, 50_005_000_000, 20_000_000),
            (OrderSide::Buy, 50_000_000_000, 50_000_000),
            // An ask at 49.999 is placed at 50.000, at 50.001 at 50.005.
            (OrderSide::Sell, 49_999_000_000, 50_000_000),
            (OrderSide::Sell, 50_001_000_000, 20_000_000),
            (OrderSide::Sell, 50_000_000_000, 50_000_000),
        ] {
            let got = instr0_min_qty_on_step_raw(side, price);
            assert_eq!(got, min, "{side:?} {price}");
        }
    }

    #[test]
    fn a_resting_bid_is_below_bps_under_the_best_bid_floored_to_the_step() {
        // 500 bps under 76.0 is 72.2, on its 0.005 step.
        assert_eq!(bid_below_raw(76_000_000_000, 500), 72_200_000_000);
        // 333 bps under is 73.4692: floored to 73.465.
        assert_eq!(bid_below_raw(76_000_000_000, 333), 73_465_000_000);
        // `rest-touch`: at the best bid, floored to the step.
        assert_eq!(bid_below_raw(76_717_442_637, 0), 76_715_000_000);
        // Nothing is left of the best bid.
        assert_eq!(bid_below_raw(76_000_000_000, 10_000), 0);
        assert_eq!(bid_below_raw(76_000_000_000, 20_000), 0);
    }
}
