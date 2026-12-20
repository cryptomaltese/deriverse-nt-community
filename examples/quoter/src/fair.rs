//! Fair value F = R + B: R the reference mid, B an exponential average of
//! (venue mid − R) with a half-life, updated on irregular samples.

use deriverse_nt::common::consts::DF;

/// The basis B, USD.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct Basis {
    value: Option<f64>,
    first_ns: u64,
    last_ns: u64,
}

impl Basis {
    /// Folds one observation `x` = venue mid − R taken at `now_ns`: the first
    /// sets B; each later one moves B by `1 − 2^(−Δt / half_life)` of the gap,
    /// Δt the time since the previous one.
    pub fn update(&mut self, now_ns: u64, x: f64, half_life_s: f64) {
        match self.value {
            None => {
                self.value = Some(x);
                self.first_ns = now_ns;
            }
            Some(b) => {
                let dt_s = now_ns.saturating_sub(self.last_ns) as f64 / 1e9;
                let weight = 1.0 - (-dt_s / half_life_s).exp2();
                self.value = Some(b + weight * (x - b));
            }
        }
        self.last_ns = now_ns;
    }

    #[must_use]
    pub fn value(&self) -> Option<f64> {
        self.value
    }

    /// B has had observations for `warmup_s` since its first.
    #[must_use]
    pub fn warmed(&self, now_ns: u64, warmup_s: f64) -> bool {
        self.value.is_some() && now_ns.saturating_sub(self.first_ns) as f64 / 1e9 >= warmup_s
    }
}

/// |F − venue mid| / venue mid in bps, `f` and `venue_mid` USD.
#[must_use]
pub fn fair_gap_bps(f: f64, venue_mid: f64) -> f64 {
    (f - venue_mid).abs() / venue_mid * 1e4
}

/// What one basis observation reads.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Observed {
    /// R, USD, and its age, s.
    pub r_mid: f64,
    pub r_age_s: f64,
    /// The venue's touch, raw, the size at each side of it, nano-SOL, and the
    /// age of its last quote, s.
    pub venue_bid: i64,
    pub venue_ask: i64,
    pub venue_bid_size: i64,
    pub venue_ask_size: i64,
    pub venue_age_s: f64,
    /// The strategy's own live orders: (price, raw; remaining quantity,
    /// nano-SOL).
    pub own_bid: Option<(i64, i64)>,
    pub own_ask: Option<(i64, i64)>,
}

/// A side of the venue's touch at `price` of `size` holds only the
/// strategy's own order `own` (price, remaining quantity): at its price
/// with a size no more than its remaining quantity.
#[must_use]
pub(crate) fn only_own(own: Option<(i64, i64)>, price: i64, size: i64) -> bool {
    own.is_some_and(|(p, left)| p == price && size <= left)
}

/// venue mid − R, when R is fresh (age ≤ `ref_stale_s`), the venue's quote
/// is fresh (age ≤ `venue_stale_s`) and two-sided (bid under ask), and
/// neither side of the touch holds only the strategy's own order
/// ([`only_own`]).
#[must_use]
pub fn basis_observation(o: &Observed, ref_stale_s: f64, venue_stale_s: f64) -> Option<f64> {
    let own_touch = only_own(o.own_bid, o.venue_bid, o.venue_bid_size)
        || only_own(o.own_ask, o.venue_ask, o.venue_ask_size);
    let usable = o.r_age_s <= ref_stale_s
        && o.venue_age_s <= venue_stale_s
        && o.venue_bid < o.venue_ask
        && !own_touch;
    usable.then(|| (o.venue_bid + o.venue_ask) as f64 / 2.0 / DF as f64 - o.r_mid)
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: u64 = 1_000_000_000;

    #[test]
    fn the_first_observation_sets_the_basis_and_one_half_life_later_it_moves_half_way() {
        let mut b = Basis::default();
        assert_eq!(b.value(), None);
        b.update(10 * S, 0.05, 300.0);
        assert_eq!(b.value(), Some(0.05));
        // 300 s later, an observation of 0.15: half the 0.10 gap.
        b.update(310 * S, 0.15, 300.0);
        assert!((b.value().expect("set") - 0.10).abs() < 1e-12);
        // No time passed: no move.
        b.update(310 * S, 9.0, 300.0);
        assert!((b.value().expect("set") - 0.10).abs() < 1e-12);
        // Two half-lives: three quarters of the gap.
        b.update(910 * S, 0.50, 300.0);
        assert!((b.value().expect("set") - 0.40).abs() < 1e-12);
    }

    #[test]
    fn the_fair_gap_is_the_distance_from_f_to_the_venue_mid_in_bps_of_the_mid() {
        // F 62.093 against a venue mid of 62.000: 15 bps.
        assert!((fair_gap_bps(62.093, 62.0) - 15.0).abs() < 1e-9);
        assert!((fair_gap_bps(61.907, 62.0) - 15.0).abs() < 1e-9);
        assert!(fair_gap_bps(62.0, 62.0).abs() < 1e-12);
    }

    #[test]
    fn warm_up_counts_from_the_first_observation() {
        let mut b = Basis::default();
        assert!(!b.warmed(100 * S, 60.0));
        b.update(100 * S, 0.0, 300.0);
        assert!(!b.warmed(160 * S - 1, 60.0));
        assert!(b.warmed(160 * S, 60.0));
    }

    /// 0.15 SOL and 1 SOL, nano-SOL.
    const QTY: i64 = 150_000_000;
    const ONE_SOL: i64 = 1_000_000_000;

    fn seen() -> Observed {
        Observed {
            r_mid: 61.95,
            r_age_s: 0.8,
            venue_bid: 61_990_000_000,
            venue_ask: 62_010_000_000,
            venue_bid_size: ONE_SOL,
            venue_ask_size: ONE_SOL,
            venue_age_s: 3.0,
            own_bid: None,
            own_ask: None,
        }
    }

    #[test]
    fn an_observation_is_the_venue_mid_less_r_when_both_are_fresh() {
        let x = basis_observation(&seen(), 5.0, 60.0).expect("fresh");
        assert!((x - 0.05).abs() < 1e-9);
        // At the bounds: still fresh.
        let edge = Observed {
            r_age_s: 5.0,
            venue_age_s: 60.0,
            ..seen()
        };
        assert!(basis_observation(&edge, 5.0, 60.0).is_some());
    }

    #[test]
    fn a_stale_side_or_a_book_that_is_not_two_sided_gives_no_observation() {
        let none = |o: Observed| basis_observation(&o, 5.0, 60.0);
        assert_eq!(
            none(Observed {
                r_age_s: 5.01,
                ..seen()
            }),
            None
        );
        assert_eq!(
            none(Observed {
                venue_age_s: 60.5,
                ..seen()
            }),
            None
        );
        assert_eq!(
            none(Observed {
                venue_ask: 61_990_000_000,
                ..seen()
            }),
            None
        );
    }

    #[test]
    fn a_touch_that_holds_only_the_strategy_s_own_order_gives_no_observation() {
        let none = |o: Observed| basis_observation(&o, 5.0, 60.0);
        // The level's size is the order's remaining quantity, or less (the
        // venue saw a fill the node has not yet).
        for size in [QTY, QTY - 1] {
            assert_eq!(
                none(Observed {
                    venue_bid_size: size,
                    own_bid: Some((61_990_000_000, QTY)),
                    ..seen()
                }),
                None
            );
            assert_eq!(
                none(Observed {
                    venue_ask_size: size,
                    own_ask: Some((62_010_000_000, QTY)),
                    ..seen()
                }),
                None
            );
        }
        // Own orders behind the touch leave it the market's.
        let behind = Observed {
            venue_bid_size: QTY,
            venue_ask_size: QTY,
            own_bid: Some((61_980_000_000, QTY)),
            own_ask: Some((62_020_000_000, QTY)),
            ..seen()
        };
        assert!(none(behind).is_some());
    }

    #[test]
    fn a_touch_level_the_strategy_shares_with_another_order_gives_an_observation() {
        let x = |o: Observed| basis_observation(&o, 5.0, 60.0);
        // 1 SOL at each side of the touch, 0.15 SOL of it ours.
        let shared = Observed {
            own_bid: Some((61_990_000_000, QTY)),
            own_ask: Some((62_010_000_000, QTY)),
            ..seen()
        };
        assert!((x(shared).expect("shared") - 0.05).abs() < 1e-9);
        // One nano-SOL more than ours is another order there.
        let bid_only = Observed {
            venue_bid_size: QTY + 1,
            own_bid: Some((61_990_000_000, QTY)),
            ..seen()
        };
        assert!(x(bid_only).is_some());
        // After a partial fill the remaining quantity is what is ours.
        let partly_filled = Observed {
            venue_ask_size: QTY / 3 + 1,
            own_ask: Some((62_010_000_000, QTY / 3)),
            ..seen()
        };
        assert!(x(partly_filled).is_some());
        let alone_after_fill = Observed {
            venue_ask_size: QTY / 3,
            ..partly_filled
        };
        assert_eq!(x(alone_after_fill), None);
    }

    #[test]
    fn one_side_shared_and_the_other_only_the_strategy_s_gives_no_observation() {
        let none = |o: Observed| basis_observation(&o, 5.0, 60.0);
        assert_eq!(
            none(Observed {
                venue_ask_size: QTY,
                own_bid: Some((61_990_000_000, QTY)),
                own_ask: Some((62_010_000_000, QTY)),
                ..seen()
            }),
            None
        );
        assert_eq!(
            none(Observed {
                venue_bid_size: QTY,
                own_bid: Some((61_990_000_000, QTY)),
                own_ask: Some((62_010_000_000, QTY)),
                ..seen()
            }),
            None
        );
    }
}
