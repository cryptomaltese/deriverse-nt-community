//! One side's order, through the events and actions that move it:
//! none → pending (submitted) → resting (accepted) → cancelling (cancel sent)
//! → none; resting → modifying (modify sent) → resting, or → cancelling (a
//! mass cancel). Prices raw.

use nautilus_model::identifiers::ClientOrderId;

use crate::requote::{side_action, Action, SideView};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrderState {
    None,
    Pending {
        price: i64,
    },
    Resting {
        price: i64,
    },
    /// `replace`: cancelled for a requote; its replacement goes once the
    /// cancel is answered.
    Cancelling {
        price: i64,
        replace: bool,
    },
    /// A modify is sent and not yet answered; `price`: where the order
    /// rested when it was sent.
    Modifying {
        price: i64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SideState {
    pub order: Option<ClientOrderId>,
    pub state: OrderState,
    /// The side's last submit, cancel or modify, or the arrival of its
    /// modify's refusal.
    pub last_action_ns: Option<u64>,
    /// The last order was cancelled for a requote; its replacement is due.
    pub replace: bool,
    /// Refused cancels in a row of the side's order while the node held it
    /// open.
    pub cancels_refused: u32,
    /// Refused modifies in a row of the side's order.
    pub modifies_refused: u32,
}

impl Default for SideState {
    fn default() -> Self {
        Self {
            order: None,
            state: OrderState::None,
            last_action_ns: None,
            replace: false,
            cancels_refused: 0,
            modifies_refused: 0,
        }
    }
}

/// The reason of the node's own `OrderModifyRejected` or
/// `OrderCancelRejected` when its in-flight check gives up on a modify or a
/// cancel (nautilus-live 0.69.0, `src/execution/manager.rs:132`, emitted at
/// line 2138 for an order pending an update or a cancel, under the
/// `RetainUnresolved` recovery policy the adapter requires).
pub const INFLIGHT_TIMEOUT: &str = "INFLIGHT_TIMEOUT";

/// Whether a modify's or a cancel's refusal (the node's rejection when
/// `rejected`, else a denial) with `reason` is the node's in-flight
/// time-out: the command is not answered yet, and the side stays modifying,
/// or cancelling.
#[must_use]
pub fn inflight_timed_out(rejected: bool, reason: &str) -> bool {
    rejected && reason == INFLIGHT_TIMEOUT
}

/// The most refusals in a row of either side (`SideState::refused_in_row`).
#[must_use]
pub fn most_refused_in_row(sides: &[SideState; 2]) -> u32 {
    sides[0].refused_in_row().max(sides[1].refused_in_row())
}

impl SideState {
    #[must_use]
    pub fn view(&self) -> SideView {
        match self.state {
            OrderState::None => SideView::Idle {
                last_action_ns: self.last_action_ns,
                replace: self.replace,
            },
            OrderState::Pending { .. } => SideView::Pending,
            OrderState::Resting { price } => SideView::Resting {
                price,
                last_action_ns: self.last_action_ns.unwrap_or(0),
            },
            OrderState::Cancelling { .. } => SideView::Cancelling,
            OrderState::Modifying { .. } => SideView::Modifying,
        }
    }

    /// The price of the side's live order (pending, resting, cancelling, or
    /// modifying: where it rested when the modify was sent).
    #[must_use]
    pub fn live_price(&self) -> Option<i64> {
        match self.state {
            OrderState::None => None,
            OrderState::Pending { price }
            | OrderState::Resting { price }
            | OrderState::Cancelling { price, .. }
            | OrderState::Modifying { price } => Some(price),
        }
    }

    /// What the side waits for an answer to, and since when: `(submit time,
    /// "submit")` while pending, `(cancel time, "cancel")` while cancelling,
    /// `(modify time, "modify")` while modifying; `None` while it waits for
    /// none.
    #[must_use]
    pub fn waiting(&self) -> Option<(u64, &'static str)> {
        let what = match self.state {
            OrderState::Pending { .. } => "submit",
            OrderState::Cancelling { .. } => "cancel",
            OrderState::Modifying { .. } => "modify",
            OrderState::None | OrderState::Resting { .. } => return None,
        };
        Some((self.last_action_ns?, what))
    }

    /// The side's refusals in a row: the larger of its refused cancels and
    /// its refused modifies.
    #[must_use]
    pub fn refused_in_row(&self) -> u32 {
        self.cancels_refused.max(self.modifies_refused)
    }

    /// While paused or stale: whether the side's order is due a cancel at
    /// `now_ns`: it rests (no cancel of it is out) and `gap_ns` has passed
    /// since the side's last action.
    #[must_use]
    pub fn stray_cancel_due(&self, now_ns: u64, gap_ns: u64) -> bool {
        side_action(now_ns, self.view(), None, 1, gap_ns) == Action::Cancel
    }

    /// A submit of `id` at `price` goes out at `now_ns`.
    pub fn submitted(&mut self, id: ClientOrderId, price: i64, now_ns: u64) {
        self.order = Some(id);
        self.state = OrderState::Pending { price };
        self.last_action_ns = Some(now_ns);
        self.replace = false;
        self.cancels_refused = 0;
        self.modifies_refused = 0;
    }

    /// `OrderAccepted`: a pending order rests, at the node's price when it
    /// has one; the refused modifies in a row end.
    pub fn accepted(&mut self, node_price: Option<i64>) {
        self.modifies_refused = 0;
        if let OrderState::Pending { price } = self.state {
            self.state = OrderState::Resting {
                price: node_price.unwrap_or(price),
            };
        }
    }

    /// `OrderUpdated` with a new price: the live price moves; a modifying
    /// order rests at it; the refused modifies in a row end.
    pub fn updated(&mut self, price: i64) {
        self.modifies_refused = 0;
        self.state = match self.state {
            OrderState::None => OrderState::None,
            OrderState::Pending { .. } => OrderState::Pending { price },
            OrderState::Resting { .. } | OrderState::Modifying { .. } => {
                OrderState::Resting { price }
            }
            OrderState::Cancelling { replace, .. } => OrderState::Cancelling { price, replace },
        };
    }

    /// A modify of the resting order goes out at `now_ns`; `false` when
    /// nothing rests.
    pub fn modify_sent(&mut self, now_ns: u64) -> bool {
        let OrderState::Resting { price } = self.state else {
            return false;
        };
        self.state = OrderState::Modifying { price };
        self.last_action_ns = Some(now_ns);
        true
    }

    /// A refused modify (`OrderModifyRejected`, `OrderModifyDenied`, or the
    /// modify's call failed) arrived at `now_ns`: a modifying order rests
    /// again where it rested (at the node's price when it has one), its last
    /// action now, one more refused in a row. Nothing changes in any other
    /// state.
    pub fn modify_refused(&mut self, now_ns: u64, node_price: Option<i64>) {
        if matches!(self.state, OrderState::Modifying { .. }) {
            self.modifies_refused += 1;
        }
        self.modify_unsent(now_ns, node_price);
    }

    /// A modify refused because its transaction is identical to one already
    /// signed: not sent, so not counted; else as [`Self::modify_refused`].
    pub fn modify_unsent(&mut self, now_ns: u64, node_price: Option<i64>) {
        let OrderState::Modifying { price } = self.state else {
            return;
        };
        self.state = OrderState::Resting {
            price: node_price.unwrap_or(price),
        };
        self.last_action_ns = Some(now_ns);
    }

    /// A cancel of the resting order goes out at `now_ns`; `false` when
    /// nothing rests.
    pub fn cancel_sent(&mut self, now_ns: u64, replace: bool) -> bool {
        let OrderState::Resting { price } = self.state else {
            return false;
        };
        self.state = OrderState::Cancelling { price, replace };
        self.last_action_ns = Some(now_ns);
        true
    }

    /// A mass cancel goes out at `now_ns`: a resting or modifying order is
    /// cancelling (not for a requote), a pending one stays pending, and a side
    /// with no order has no replacement due. A side already cancelling stays
    /// so: when its cancel was for a requote, the replacement is still due at
    /// its `OrderCanceled`.
    pub fn mass_cancel_sent(&mut self, now_ns: u64) {
        if let OrderState::Modifying { price } = self.state {
            self.state = OrderState::Resting { price };
        }
        self.cancel_sent(now_ns, false);
        self.replace = false;
    }

    /// `OrderCanceled`: none; the replacement is due when the cancel was for
    /// a requote.
    pub fn canceled(&mut self) {
        let replace = matches!(self.state, OrderState::Cancelling { replace: true, .. });
        self.clear(replace);
    }

    /// `OrderRejected`, `OrderDenied`, `OrderExpired`, or the submit's call
    /// failed: none, no replacement.
    pub fn ended(&mut self) {
        self.clear(false);
    }

    /// `OrderFilled`: none when the fill closed the order.
    pub fn filled(&mut self, closed: bool) {
        if closed {
            self.clear(false);
        }
    }

    /// A refused cancel (`OrderCancelRejected`, `OrderCancelDenied`, or the
    /// cancel's call failed): resting again while the node's order is open
    /// (at its price when it has one), one more refused in a row; none when
    /// it is closed.
    pub fn cancel_refused(&mut self, open: bool, node_price: Option<i64>) {
        self.cancels_refused += 1;
        self.cancel_unsent(open, node_price);
    }

    /// A cancel refused because its transaction is identical to one already
    /// signed: not sent, so not counted; else as [`Self::cancel_refused`].
    pub fn cancel_unsent(&mut self, open: bool, node_price: Option<i64>) {
        if !open {
            self.clear(false);
            return;
        }
        if let OrderState::Cancelling { price, .. } = self.state {
            self.state = OrderState::Resting {
                price: node_price.unwrap_or(price),
            };
        }
    }

    fn clear(&mut self, replace: bool) {
        self.order = None;
        self.state = OrderState::None;
        self.replace = replace;
        self.cancels_refused = 0;
        self.modifies_refused = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::requote::{plan, side_action_by, RequoteBy};

    const P: i64 = 61_980_000_000;
    const Q: i64 = 61_975_000_000;
    const T0: u64 = 1_000;

    fn id() -> ClientOrderId {
        ClientOrderId::from("O-1")
    }

    fn resting() -> SideState {
        let mut s = SideState::default();
        s.submitted(id(), P, T0);
        s.accepted(None);
        s
    }

    #[test]
    fn a_submit_is_pending_then_rests_at_the_node_s_price() {
        let mut s = SideState::default();
        assert_eq!(s.live_price(), None);
        s.submitted(id(), P, T0);
        assert_eq!(s.order, Some(id()));
        assert_eq!(s.state, OrderState::Pending { price: P });
        assert_eq!(s.view(), SideView::Pending);
        assert_eq!(s.last_action_ns, Some(T0));
        assert_eq!(s.live_price(), Some(P));
        // The venue placed it elsewhere: the node's price wins.
        s.accepted(Some(Q));
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert_eq!(
            s.view(),
            SideView::Resting {
                price: Q,
                last_action_ns: T0
            }
        );
        // Without one, the price sent.
        assert_eq!(resting().state, OrderState::Resting { price: P });
    }

    #[test]
    fn a_cancel_not_sent_rests_the_side_again_and_is_not_counted() {
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 5, false));
        s.cancel_unsent(true, Some(Q));
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert_eq!(s.cancels_refused, 0);
        // Its next cancel waits the gap.
        assert!(!s.stray_cancel_due(T0 + 5 + 99, 100));
        assert!(s.stray_cancel_due(T0 + 5 + 100, 100));
        // The node's order is closed: none.
        assert!(s.cancel_sent(T0 + 200, false));
        s.cancel_unsent(false, None);
        assert_eq!(s.state, OrderState::None);
    }

    #[test]
    fn an_update_moves_the_live_price_in_any_live_state() {
        let mut s = SideState::default();
        s.submitted(id(), P, T0);
        s.updated(Q);
        assert_eq!(s.state, OrderState::Pending { price: Q });
        let mut s = resting();
        s.updated(Q);
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert!(s.cancel_sent(T0 + 5, true));
        s.updated(P);
        assert_eq!(
            s.state,
            OrderState::Cancelling {
                price: P,
                replace: true
            }
        );
        let mut none = SideState::default();
        none.updated(P);
        assert_eq!(none.state, OrderState::None);
    }

    #[test]
    fn a_requote_cancel_answered_makes_the_replacement_due() {
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 2_000, true));
        assert_eq!(s.view(), SideView::Cancelling);
        assert_eq!(s.last_action_ns, Some(T0 + 2_000));
        s.canceled();
        assert_eq!(s.order, None);
        assert_eq!(
            s.view(),
            SideView::Idle {
                last_action_ns: Some(T0 + 2_000),
                replace: true
            }
        );
        // A cancel not for a requote leaves no replacement due.
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 2_000, false));
        s.canceled();
        assert!(!s.replace);
        // The venue removed what rested (a remainder under its minimum).
        let mut s = resting();
        s.canceled();
        assert_eq!(s.state, OrderState::None);
        assert!(!s.replace);
    }

    #[test]
    fn only_a_resting_order_takes_a_cancel() {
        let mut s = SideState::default();
        assert!(!s.cancel_sent(T0, true));
        s.submitted(id(), P, T0);
        assert!(!s.cancel_sent(T0 + 1, true));
        assert_eq!(s.state, OrderState::Pending { price: P });
        assert_eq!(s.last_action_ns, Some(T0));
    }

    #[test]
    fn a_mass_cancel_takes_the_resting_order_and_leaves_a_pending_one() {
        let mut s = resting();
        s.replace = true;
        s.mass_cancel_sent(T0 + 9);
        assert_eq!(
            s.state,
            OrderState::Cancelling {
                price: P,
                replace: false
            }
        );
        assert_eq!(s.last_action_ns, Some(T0 + 9));
        assert!(!s.replace);
        let mut p = SideState::default();
        p.submitted(id(), P, T0);
        p.mass_cancel_sent(T0 + 9);
        assert_eq!(p.state, OrderState::Pending { price: P });
        assert_eq!(p.last_action_ns, Some(T0));
    }

    #[test]
    fn a_refusal_ends_the_order_with_no_replacement_and_keeps_the_gap() {
        let mut s = SideState {
            replace: true,
            ..SideState::default()
        };
        s.submitted(id(), P, T0);
        s.ended();
        assert_eq!(
            s.view(),
            SideView::Idle {
                last_action_ns: Some(T0),
                replace: false
            }
        );
        assert_eq!(s.order, None);
    }

    #[test]
    fn a_fill_that_closes_the_order_ends_it_and_a_partial_one_does_not() {
        let mut s = resting();
        s.filled(false);
        assert_eq!(s.state, OrderState::Resting { price: P });
        s.filled(true);
        assert_eq!(s.state, OrderState::None);
        assert!(!s.replace);
        // Closed while its requote cancel was out: no replacement at once.
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 1, true));
        s.filled(true);
        assert_eq!(
            s.view(),
            SideView::Idle {
                last_action_ns: Some(T0 + 1),
                replace: false
            }
        );
    }

    const MS: u64 = 1_000_000;

    #[test]
    fn a_pause_with_a_refused_cancel_cancels_at_most_once_per_gap() {
        // An order rests from T0; a pause holds 10 s with a decision every
        // 500 ms, and the adapter refuses each cancel while the node holds
        // the order open.
        let gap = 2_000 * MS;
        let mut s = resting();
        let mut cancels = Vec::new();
        let mut t = T0 + 500 * MS;
        while t <= T0 + 10_000 * MS {
            if s.stray_cancel_due(t, gap) {
                assert!(s.cancel_sent(t, false));
                cancels.push(t);
                // Asked and not yet answered: no second cancel.
                assert!(!s.stray_cancel_due(t + gap, gap));
                s.cancel_refused(true, None);
            }
            t += 500 * MS;
        }
        assert_eq!(
            cancels,
            vec![
                T0 + 2_000 * MS,
                T0 + 4_000 * MS,
                T0 + 6_000 * MS,
                T0 + 8_000 * MS,
                T0 + 10_000 * MS
            ]
        );
        // Nothing rests: nothing is due.
        assert!(!SideState::default().stray_cancel_due(T0 + gap, gap));
    }

    #[test]
    fn refused_cancels_count_in_a_row_until_the_order_ends_or_another_is_sent() {
        let mut s = resting();
        for n in 1..=3 {
            assert!(s.cancel_sent(T0 + n, false));
            s.cancel_refused(true, None);
            assert_eq!(s.cancels_refused, u32::try_from(n).expect("small"));
        }
        // The node holds it closed: the order ends, the count with it.
        assert!(s.cancel_sent(T0 + 4, false));
        s.cancel_refused(false, None);
        assert_eq!(s.cancels_refused, 0);
        // A new order starts from zero.
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 1, false));
        s.cancel_refused(true, None);
        s.submitted(ClientOrderId::from("O-2"), P, T0 + 2);
        assert_eq!(s.cancels_refused, 0);
        // A cancel answered ends the order and the count.
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 1, false));
        s.cancel_refused(true, None);
        assert!(s.cancel_sent(T0 + 2, false));
        s.canceled();
        assert_eq!(s.cancels_refused, 0);
    }

    #[test]
    fn a_side_waits_from_its_submit_or_its_cancel_until_the_answer() {
        let mut s = SideState::default();
        assert_eq!(s.waiting(), None);
        s.submitted(id(), P, T0);
        assert_eq!(s.waiting(), Some((T0, "submit")));
        // A mass cancel leaves a pending order waiting since its submit.
        s.mass_cancel_sent(T0 + 5);
        assert_eq!(s.waiting(), Some((T0, "submit")));
        s.accepted(None);
        assert_eq!(s.waiting(), None);
        assert!(s.cancel_sent(T0 + 10, true));
        assert_eq!(s.waiting(), Some((T0 + 10, "cancel")));
        // A mass cancel while the cancel is out: still since the cancel.
        s.mass_cancel_sent(T0 + 20);
        assert_eq!(s.waiting(), Some((T0 + 10, "cancel")));
        // Refused while the node holds it open: it rests, nothing awaited.
        s.cancel_refused(true, None);
        assert_eq!(s.waiting(), None);
        // A mass cancel of the resting order: waiting since the mass cancel.
        s.mass_cancel_sent(T0 + 30);
        assert_eq!(s.waiting(), Some((T0 + 30, "cancel")));
        s.canceled();
        assert_eq!(s.waiting(), None);
    }

    #[test]
    fn a_modify_holds_the_side_at_its_old_price_until_the_answer() {
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        assert_eq!(s.state, OrderState::Modifying { price: P });
        assert_eq!(s.view(), SideView::Modifying);
        assert_eq!(s.live_price(), Some(P));
        assert_eq!(s.last_action_ns, Some(T0 + 2_000));
        assert_eq!(s.waiting(), Some((T0 + 2_000, "modify")));
        // No second modify while one is out, and none of a pending order.
        assert!(!s.modify_sent(T0 + 3_000));
        let mut p = SideState::default();
        p.submitted(id(), P, T0);
        assert!(!p.modify_sent(T0 + 1));
    }

    #[test]
    fn the_node_s_in_flight_time_out_leaves_the_side_modifying_since_its_modify() {
        // Only the node's own rejection with that reason is a time-out; a
        // denial (nothing sent) and any other reason are refusals.
        assert!(inflight_timed_out(true, "INFLIGHT_TIMEOUT"));
        assert!(!inflight_timed_out(true, "DERIVERSE_EXPIRED"));
        assert!(!inflight_timed_out(false, "INFLIGHT_TIMEOUT"));
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        // The time-out moves nothing: the side holds, waits since its modify,
        // and has no refusal counted.
        let held = s;
        assert_eq!(held.view(), SideView::Modifying);
        assert_eq!(held.waiting(), Some((T0 + 2_000, "modify")));
        assert_eq!(held.refused_in_row(), 0);
        let p = plan(
            T0 + 60_000_000_000,
            [held.view(), SideState::default().view()],
            [Some((Q - 5_000_000, 150_000_000)), None],
            [0, 0],
            2,
            2_000,
            RequoteBy::Replace,
        );
        assert_eq!(p.actions, [Action::Hold, Action::Hold]);
        assert!(p.replaces.is_empty());
        // The late update rests it at the new price.
        s.updated(Q);
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert_eq!(s.refused_in_row(), 0);
        assert_eq!(s.waiting(), None);
        // A late rejection with another reason (the adapter's expiry) is an
        // ordinary refusal: resting at the node's price, one refused.
        let mut expired = held;
        expired.modify_refused(T0 + 90_000, Some(P));
        assert_eq!(expired.state, OrderState::Resting { price: P });
        assert_eq!(expired.modifies_refused, 1);
        assert_eq!(expired.last_action_ns, Some(T0 + 90_000));
    }

    #[test]
    fn a_side_held_by_a_time_out_stops_on_no_answer_counted_from_its_modify() {
        use crate::stops::{stop_reason, Limits, State, StopReason};
        let limits = Limits {
            loss_total_usd: 15.0,
            loss_hour_usd: 5.0,
            max_rejects_in_row: 5,
            max_cancel_refused_in_row: 5,
            answer_wait_s: 120.0,
            duration_s: 14_400.0,
        };
        let sent = 1_000_000_000_000;
        let mut s = resting();
        assert!(s.modify_sent(sent));
        // The node's time-out about 25 s later moves nothing (no call).
        let state = |now: u64| {
            let (since, what) = s.waiting().expect("waiting");
            assert_eq!(what, "modify");
            State {
                interrupted: false,
                pnl: 0.0,
                pnl_hour: 0.0,
                rejects_in_row: 0,
                cancel_refused_in_row: most_refused_in_row(&[s, SideState::default()]),
                waiting_s: now.saturating_sub(since) as f64 / 1e9,
                elapsed_s: 1.0,
            }
        };
        assert_eq!(stop_reason(&state(sent + 120_000_000_000), &limits), None);
        assert_eq!(
            stop_reason(&state(sent + 120_100_000_000), &limits),
            Some(StopReason::NoAnswer)
        );
    }

    #[test]
    fn the_node_s_in_flight_time_out_of_a_cancel_leaves_the_side_cancelling_since_its_cancel() {
        // A cancel's time-out is the node's rejection with that reason; a
        // denial and any other reason are refusals.
        assert!(inflight_timed_out(true, "INFLIGHT_TIMEOUT"));
        assert!(!inflight_timed_out(true, "DERIVERSE_NOT_RESTING"));
        assert!(!inflight_timed_out(false, "INFLIGHT_TIMEOUT"));
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 2_000, true));
        // The time-out moves nothing (no call): the side holds, waits since
        // its cancel, and has no refusal counted.
        let held = s;
        assert_eq!(held.view(), SideView::Cancelling);
        assert_eq!(held.waiting(), Some((T0 + 2_000, "cancel")));
        assert_eq!(held.refused_in_row(), 0);
        let p = plan(
            T0 + 60_000_000_000,
            [held.view(), SideState::default().view()],
            [Some((Q - 5_000_000, 150_000_000)), None],
            [0, 0],
            2,
            2_000,
            RequoteBy::Cancel,
        );
        assert_eq!(p.actions, [Action::Hold, Action::Hold]);
        // The cancel lands late: none, its replacement due.
        s.canceled();
        assert_eq!(s.state, OrderState::None);
        assert!(s.replace);
        // A late refusal with another reason is an ordinary one: resting at
        // the node's price, one refused.
        let mut refused = held;
        refused.cancel_refused(true, Some(P));
        assert_eq!(refused.state, OrderState::Resting { price: P });
        assert_eq!(refused.cancels_refused, 1);
    }

    #[test]
    fn a_side_held_by_a_cancel_time_out_stops_on_no_answer_counted_from_its_cancel() {
        use crate::stops::{stop_reason, Limits, State, StopReason};
        let limits = Limits {
            loss_total_usd: 15.0,
            loss_hour_usd: 5.0,
            max_rejects_in_row: 5,
            max_cancel_refused_in_row: 5,
            answer_wait_s: 120.0,
            duration_s: 14_400.0,
        };
        let sent = 1_000_000_000_000;
        let mut s = resting();
        assert!(s.cancel_sent(sent, false));
        // The node's time-out moves nothing (no call).
        let state = |now: u64| {
            let (since, what) = s.waiting().expect("waiting");
            assert_eq!(what, "cancel");
            State {
                interrupted: false,
                pnl: 0.0,
                pnl_hour: 0.0,
                rejects_in_row: 0,
                cancel_refused_in_row: most_refused_in_row(&[s, SideState::default()]),
                waiting_s: now.saturating_sub(since) as f64 / 1e9,
                elapsed_s: 1.0,
            }
        };
        assert_eq!(stop_reason(&state(sent + 120_000_000_000), &limits), None);
        assert_eq!(
            stop_reason(&state(sent + 120_100_000_000), &limits),
            Some(StopReason::NoAnswer)
        );
    }

    #[test]
    fn a_mass_cancel_takes_a_modifying_order_and_its_modify_s_answer_leaves_it_cancelling() {
        // The modify's answer after the mass cancel: an update, a refusal,
        // or the node's time-out (no call).
        for answer in ["updated", "refused", "timed out"] {
            let mut s = resting();
            assert!(s.modify_sent(T0 + 10));
            s.mass_cancel_sent(T0 + 20);
            let cancelling = |price| OrderState::Cancelling {
                price,
                replace: false,
            };
            assert_eq!(s.state, cancelling(P), "{answer}");
            assert_eq!(s.waiting(), Some((T0 + 20, "cancel")));
            match answer {
                "updated" => s.updated(Q),
                "refused" => s.modify_refused(T0 + 30, Some(P)),
                _ => {}
            }
            let price = if answer == "updated" { Q } else { P };
            assert_eq!(s.state, cancelling(price), "{answer}");
            assert_eq!(s.last_action_ns, Some(T0 + 20), "{answer}");
            assert_eq!(s.refused_in_row(), 0, "{answer}");
            assert!(!s.stray_cancel_due(T0 + 1_000_000, 2_000));
            s.canceled();
            assert_eq!(s.state, OrderState::None, "{answer}");
            assert!(!s.replace);
        }
        // The other way round: the OrderCanceled first, then the modify's
        // answer, which finds no order.
        let mut s = resting();
        assert!(s.modify_sent(T0 + 10));
        s.mass_cancel_sent(T0 + 20);
        s.canceled();
        s.updated(Q);
        assert_eq!(s.state, OrderState::None);
        s.modify_refused(T0 + 30, Some(P));
        assert_eq!(s.state, OrderState::None);
        assert_eq!(s.refused_in_row(), 0);
        // A refused mass cancel: the path of any cancelling side.
        let mut s = resting();
        assert!(s.modify_sent(T0 + 10));
        s.mass_cancel_sent(T0 + 20);
        s.cancel_refused(true, Some(Q));
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert_eq!(s.cancels_refused, 1);
    }

    #[test]
    fn an_update_rests_the_side_at_the_new_price_under_the_same_order() {
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        s.updated(Q);
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert_eq!(s.order, Some(id()));
        assert_eq!(s.waiting(), None);
        // A late update (after the node's time-out) moves a resting order.
        s.updated(P);
        assert_eq!(s.state, OrderState::Resting { price: P });
    }

    #[test]
    fn a_refused_modify_rests_at_the_old_price_and_the_gap_runs_from_the_refusal() {
        let gap = 2_000;
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        s.modify_refused(T0 + 2_500, None);
        assert_eq!(s.state, OrderState::Resting { price: P });
        assert_eq!(s.last_action_ns, Some(T0 + 2_500));
        assert_eq!(s.modifies_refused, 1);
        let off = Some(Q - 5_000_000);
        let act = |now| side_action_by(now, s.view(), off, 2, gap, RequoteBy::Replace);
        assert_eq!(act(T0 + 2_500 + gap - 1), Action::Hold);
        assert_eq!(act(T0 + 2_500 + gap), Action::Modify);
        // At the node's price when it has one.
        assert!(s.modify_sent(T0 + 5_000));
        s.modify_refused(T0 + 5_100, Some(Q));
        assert_eq!(s.state, OrderState::Resting { price: Q });
        // A refusal with no modify out changes nothing.
        let before = s;
        s.modify_refused(T0 + 6_000, None);
        assert_eq!(s, before);
    }

    #[test]
    fn a_modify_not_sent_rests_the_side_again_and_is_not_counted() {
        let gap = 2_000;
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        s.modify_unsent(T0 + 2_500, Some(Q));
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert_eq!(s.modifies_refused, 0);
        // Its next modify waits the gap, from the refusal.
        let off = Some(Q - 10_000_000);
        let act = |now| side_action_by(now, s.view(), off, 2, gap, RequoteBy::Replace);
        assert_eq!(act(T0 + 2_500 + gap - 1), Action::Hold);
        assert_eq!(act(T0 + 2_500 + gap), Action::Modify);
        // The refused ones before it stay counted.
        assert!(s.modify_sent(T0 + 5_000));
        s.modify_refused(T0 + 5_100, None);
        assert!(s.modify_sent(T0 + 8_000));
        s.modify_unsent(T0 + 8_100, None);
        assert_eq!(s.modifies_refused, 1);
    }

    #[test]
    fn a_fill_while_a_modify_is_out_ends_the_order_only_when_it_closes_it() {
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        s.filled(false);
        assert_eq!(s.state, OrderState::Modifying { price: P });
        s.filled(true);
        assert_eq!(s.state, OrderState::None);
        assert_eq!(s.order, None);
        assert!(!s.replace);
        // The modify's refusal that follows finds no order: nothing moves.
        s.modify_refused(T0 + 3_000, None);
        assert_eq!(s.state, OrderState::None);
        // A cancel answered while the modify was out (the venue removed it).
        let mut s = resting();
        assert!(s.modify_sent(T0 + 2_000));
        s.canceled();
        assert_eq!(s.state, OrderState::None);
        assert!(!s.replace);
    }

    #[test]
    fn refused_modifies_count_in_a_row_until_an_update_a_cancel_or_an_accept() {
        let mut s = resting();
        for n in 1..=3 {
            assert!(s.modify_sent(T0 + n));
            s.modify_refused(T0 + n, None);
            assert_eq!(s.refused_in_row(), u32::try_from(n).expect("small"));
        }
        assert_eq!(s.cancels_refused, 0);
        // The larger of the two counts is the side's.
        assert!(s.cancel_sent(T0 + 4, false));
        s.cancel_refused(true, None);
        assert_eq!(s.refused_in_row(), 3);
        // An update resets the refused modifies; not the refused cancels.
        s.updated(Q);
        assert_eq!(s.modifies_refused, 0);
        assert_eq!(s.refused_in_row(), 1);
        // An accept resets it.
        assert!(s.modify_sent(T0 + 5));
        s.modify_refused(T0 + 5, None);
        s.accepted(None);
        assert_eq!(s.modifies_refused, 0);
        // A cancel answered resets both.
        assert!(s.modify_sent(T0 + 6));
        s.modify_refused(T0 + 6, None);
        s.canceled();
        assert_eq!(s.refused_in_row(), 0);
        // A new order starts from zero.
        let mut s = resting();
        assert!(s.modify_sent(T0 + 1));
        s.modify_refused(T0 + 1, None);
        s.filled(true);
        s.submitted(ClientOrderId::from("O-2"), P, T0 + 2);
        assert_eq!(s.refused_in_row(), 0);
    }

    #[test]
    fn the_refused_in_a_row_stop_counts_refused_modifies_and_an_update_resets_it() {
        use crate::stops::{stop_reason, Limits, State, StopReason};
        let limits = Limits {
            loss_total_usd: 15.0,
            loss_hour_usd: 5.0,
            max_rejects_in_row: 5,
            max_cancel_refused_in_row: 5,
            answer_wait_s: 120.0,
            duration_s: 14_400.0,
        };
        let state = |sides: &[SideState; 2]| State {
            interrupted: false,
            pnl: 0.0,
            pnl_hour: 0.0,
            rejects_in_row: 0,
            cancel_refused_in_row: most_refused_in_row(sides),
            waiting_s: 0.0,
            elapsed_s: 1.0,
        };
        let mut sides = [resting(), SideState::default()];
        for n in 1..=5 {
            assert!(sides[0].modify_sent(T0 + n));
            sides[0].modify_refused(T0 + n, None);
        }
        assert_eq!(stop_reason(&state(&sides), &limits), None);
        assert!(sides[0].modify_sent(T0 + 6));
        sides[0].modify_refused(T0 + 6, None);
        assert_eq!(
            stop_reason(&state(&sides), &limits),
            Some(StopReason::CancelRefused)
        );
        // One update before the sixth: no stop.
        let mut sides = [resting(), SideState::default()];
        for n in 1..=5 {
            assert!(sides[0].modify_sent(T0 + n));
            sides[0].modify_refused(T0 + n, None);
        }
        sides[0].updated(Q);
        assert!(sides[0].modify_sent(T0 + 6));
        sides[0].modify_refused(T0 + 6, None);
        assert_eq!(stop_reason(&state(&sides), &limits), None);
    }

    #[test]
    fn a_refused_cancel_rests_again_while_the_node_s_order_is_open() {
        let mut s = resting();
        assert!(s.cancel_sent(T0 + 1, true));
        s.cancel_refused(true, Some(Q));
        assert_eq!(s.state, OrderState::Resting { price: Q });
        // Without the node's price: the price it had.
        assert!(s.cancel_sent(T0 + 2, true));
        s.cancel_refused(true, None);
        assert_eq!(s.state, OrderState::Resting { price: Q });
        assert!(s.cancel_sent(T0 + 3, true));
        s.cancel_refused(false, None);
        assert_eq!(s.state, OrderState::None);
        assert!(!s.replace);
    }
}
