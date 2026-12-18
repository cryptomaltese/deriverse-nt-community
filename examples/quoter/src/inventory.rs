//! The inventory band and the size of each side's order. Quantities are
//! nano-SOL (10⁻⁹ SOL, the venue's raw WSOL unit).

/// The band: `target ± half_width`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Band {
    pub target: i64,
    pub half_width: i64,
}

impl Band {
    #[must_use]
    pub fn upper(&self) -> i64 {
        self.target + self.half_width
    }

    #[must_use]
    pub fn lower(&self) -> i64 {
        self.target - self.half_width
    }
}

/// The bid's and the ask's size at `inventory`: `qty`, cut to the room left
/// before the band's edge it moves toward (a bid toward the upper, an ask
/// toward the lower), floored to `size_increment`; 0 at or beyond its edge.
/// The venue's minimum is applied at each side's price
/// (`price::desired_orders`).
#[must_use]
pub fn order_sizes(inventory: i64, band: Band, qty: i64, size_increment: i64) -> (i64, i64) {
    let size = |room: i64| {
        let cut = qty.min(room).max(0);
        cut / size_increment.max(1) * size_increment.max(1)
    };
    (
        size(band.upper() - inventory),
        size(inventory - band.lower()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const SOL: i64 = 1_000_000_000;
    /// Target 1.1 SOL, band ±0.5 SOL, orders of 0.15.
    const BAND: Band = Band {
        target: 1_100_000_000,
        half_width: 500_000_000,
    };
    const QTY: i64 = 150_000_000;

    fn sizes(inv: i64) -> (i64, i64) {
        order_sizes(inv, BAND, QTY, 1)
    }

    #[test]
    fn inside_the_band_both_sides_quote_the_config_quantity() {
        assert_eq!(BAND.upper(), 16 * SOL / 10);
        assert_eq!(BAND.lower(), 6 * SOL / 10);
        assert_eq!(sizes(1_100_000_000), (QTY, QTY));
    }

    #[test]
    fn the_last_order_before_an_edge_is_cut_to_the_room_left() {
        // 0.1 SOL left under the upper edge: a bid of 0.1.
        assert_eq!(sizes(1_500_000_000), (100_000_000, QTY));
        // 0.02 left over the lower edge: an ask of 0.02.
        assert_eq!(sizes(620_000_000), (QTY, 20_000_000));
        // Less than any minimum left: that size, whatever the venue takes.
        assert_eq!(sizes(1_590_000_000), (10_000_000, QTY));
        assert_eq!(sizes(619_999_999), (QTY, 19_999_999));
    }

    #[test]
    fn at_or_beyond_the_upper_edge_no_bid_and_at_or_beyond_the_lower_no_ask() {
        assert_eq!(sizes(1_600_000_000), (0, QTY));
        assert_eq!(sizes(2_000_000_000), (0, QTY));
        assert_eq!(sizes(600_000_000), (QTY, 0));
        assert_eq!(sizes(0), (QTY, 0));
    }

    #[test]
    fn a_cut_size_floors_to_the_size_increment() {
        // 0.099999995 left at an increment of 1e-8: 0.09999999.
        let s = order_sizes(1_500_000_005, BAND, QTY, 10);
        assert_eq!(s.0, 99_999_990);
    }
}
