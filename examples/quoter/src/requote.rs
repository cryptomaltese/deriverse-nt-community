//! What one side does at a decision: hold, submit a new order, cancel the
//! one that rests, or modify it; and both sides' actions at one decision.

use crate::price::step_at;

/// How a resting order whose price is off is requoted: `Cancel`, cancelled,
/// and its replacement submitted once the cancel is answered; `Replace`, one
/// modify to the desired price (the venue's quote replace).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RequoteBy {
    #[default]
    Cancel,
    Replace,
}

impl RequoteBy {
    /// The config's word.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::Replace => "replace",
        }
    }

    /// The mode the config's word names.
    #[must_use]
    pub fn parse(word: &str) -> Option<Self> {
        match word {
            "cancel" => Some(Self::Cancel),
            "replace" => Some(Self::Replace),
            _ => None,
        }
    }
}

/// One side's order, as the decision sees it. `last_action_ns`: when the
/// side last sent a submit, a cancel or a modify (`None`: never).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SideView {
    /// No order. `replace`: the side's last order was cancelled to be
    /// replaced, and the replacement is not yet sent.
    Idle {
        last_action_ns: Option<u64>,
        replace: bool,
    },
    /// Submitted, not yet accepted or refused.
    Pending,
    /// Accepted and open at `price` (raw).
    Resting { price: i64, last_action_ns: u64 },
    /// A cancel is sent and not yet answered.
    Cancelling,
    /// A modify is sent and not yet answered.
    Modifying,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Hold,
    Submit,
    Cancel,
    Modify,
}

/// `side_action_by` by cancel.
#[must_use]
pub fn side_action(
    now_ns: u64,
    view: SideView,
    desired: Option<i64>,
    requote_steps: u32,
    gap_ns: u64,
) -> Action {
    side_action_by(
        now_ns,
        view,
        desired,
        requote_steps,
        gap_ns,
        RequoteBy::Cancel,
    )
}

/// The side's action at `now_ns` toward `desired` (raw price; `None`: no
/// order on this side):
/// - idle: submit when an order is desired and either it completes a
///   replacement or `gap_ns` has passed since the side's last action;
/// - resting: when no order is desired or the resting price is at least
///   `requote_steps` price steps (the step at the desired price) from the
///   desired one, and `gap_ns` has passed since the side's last action:
///   modify when an order is desired and `requote_by` is `Replace`, else
///   cancel;
/// - pending, cancelling or modifying: hold.
#[must_use]
pub fn side_action_by(
    now_ns: u64,
    view: SideView,
    desired: Option<i64>,
    requote_steps: u32,
    gap_ns: u64,
    requote_by: RequoteBy,
) -> Action {
    let gap_passed = |last: u64| now_ns.saturating_sub(last) >= gap_ns;
    match view {
        SideView::Idle {
            last_action_ns,
            replace,
        } => {
            let may = replace || last_action_ns.is_none_or(gap_passed);
            if desired.is_some() && may {
                Action::Submit
            } else {
                Action::Hold
            }
        }
        SideView::Resting {
            price,
            last_action_ns,
        } => {
            let off = match desired {
                None => true,
                Some(d) => {
                    let bound = i128::from(step_at(d)) * i128::from(requote_steps);
                    (i128::from(price) - i128::from(d)).abs() >= bound
                }
            };
            if !(off && gap_passed(last_action_ns)) {
                Action::Hold
            } else if desired.is_some() && requote_by == RequoteBy::Replace {
                Action::Modify
            } else {
                Action::Cancel
            }
        }
        SideView::Pending | SideView::Cancelling | SideView::Modifying => Action::Hold,
    }
}

/// One order's modify: its side (0 bid, 1 ask), the desired price (raw) and
/// the whole quantity asked (nano-SOL): its filled quantity plus the desired
/// one, so that the desired quantity rests after it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Replace {
    pub side: usize,
    pub price: i64,
    pub quantity: i64,
}

/// Both sides' actions at one decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Plan {
    /// Bid, ask.
    pub actions: [Action; 2],
    /// The sides whose action is `Modify`, bid first: one modify call.
    pub replaces: Vec<Replace>,
}

/// Both sides' actions at `now_ns` (`side_action_by` each), `desired` and
/// `filled` (nano-SOL, the side's order's filled quantity) bid first.
#[must_use]
pub fn plan(
    now_ns: u64,
    views: [SideView; 2],
    desired: [Option<(i64, i64)>; 2],
    filled: [i64; 2],
    requote_steps: u32,
    gap_ns: u64,
    requote_by: RequoteBy,
) -> Plan {
    let actions = [0, 1].map(|side| {
        side_action_by(
            now_ns,
            views[side],
            desired[side].map(|(price, _)| price),
            requote_steps,
            gap_ns,
            requote_by,
        )
    });
    let replaces = (0..2)
        .filter(|side| actions[*side] == Action::Modify)
        .filter_map(|side| {
            let (price, quantity) = desired[side]?;
            Some(Replace {
                side,
                price,
                quantity: filled[side] + quantity,
            })
        })
        .collect();
    Plan { actions, replaces }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: u64 = 1_000_000;
    const GAP: u64 = 2_000 * MS;
    const T0: u64 = 1_000_000 * MS;
    /// 61.980 and the prices 1 and 2 steps of 0.005 under it.
    const P: i64 = 61_980_000_000;
    const ONE_STEP: i64 = 61_975_000_000;
    const TWO_STEPS: i64 = 61_970_000_000;

    fn resting(last: u64) -> SideView {
        SideView::Resting {
            price: P,
            last_action_ns: last,
        }
    }

    #[test]
    fn a_resting_order_moves_only_at_requote_steps_from_the_desired_price() {
        let now = T0 + GAP;
        assert_eq!(side_action(now, resting(T0), Some(P), 2, GAP), Action::Hold);
        assert_eq!(
            side_action(now, resting(T0), Some(ONE_STEP), 2, GAP),
            Action::Hold
        );
        assert_eq!(
            side_action(now, resting(T0), Some(TWO_STEPS), 2, GAP),
            Action::Cancel
        );
        // Upward the same.
        assert_eq!(
            side_action(now, resting(T0), Some(61_990_000_000), 2, GAP),
            Action::Cancel
        );
        assert_eq!(
            side_action(now, resting(T0), Some(61_985_000_000), 2, GAP),
            Action::Hold
        );
    }

    #[test]
    fn no_requote_sooner_than_the_gap_after_the_side_s_last_action() {
        let early = T0 + GAP - 1;
        assert_eq!(
            side_action(early, resting(T0), Some(TWO_STEPS), 2, GAP),
            Action::Hold
        );
        assert_eq!(
            side_action(T0 + GAP, resting(T0), Some(TWO_STEPS), 2, GAP),
            Action::Cancel
        );
    }

    #[test]
    fn a_resting_order_no_longer_desired_is_cancelled_under_the_same_gap() {
        assert_eq!(side_action(T0 + 1, resting(T0), None, 2, GAP), Action::Hold);
        assert_eq!(
            side_action(T0 + GAP, resting(T0), None, 2, GAP),
            Action::Cancel
        );
    }

    #[test]
    fn an_idle_side_submits_under_the_gap_and_a_replacement_at_once() {
        // After a fill took the order off, 1 s after the last action: wait.
        let after_fill = SideView::Idle {
            last_action_ns: Some(T0),
            replace: false,
        };
        assert_eq!(
            side_action(T0 + 1_000 * MS, after_fill, Some(P), 2, GAP),
            Action::Hold
        );
        assert_eq!(
            side_action(T0 + GAP, after_fill, Some(P), 2, GAP),
            Action::Submit
        );
        // The cancel of a replacement was answered: submit now.
        let replacing = SideView::Idle {
            last_action_ns: Some(T0),
            replace: true,
        };
        assert_eq!(
            side_action(T0 + 500 * MS, replacing, Some(P), 2, GAP),
            Action::Submit
        );
        // Never acted: submit.
        let fresh = SideView::Idle {
            last_action_ns: None,
            replace: false,
        };
        assert_eq!(side_action(T0, fresh, Some(P), 2, GAP), Action::Submit);
        // Nothing desired: hold.
        assert_eq!(side_action(T0 + GAP, replacing, None, 2, GAP), Action::Hold);
    }

    #[test]
    fn a_side_waiting_for_an_answer_holds() {
        for view in [SideView::Pending, SideView::Cancelling] {
            assert_eq!(
                side_action(T0 + 10 * GAP, view, Some(TWO_STEPS), 2, GAP),
                Action::Hold
            );
            assert_eq!(side_action(T0 + 10 * GAP, view, None, 2, GAP), Action::Hold);
        }
    }

    fn by(now: u64, view: SideView, desired: Option<i64>, requote_by: RequoteBy) -> Action {
        side_action_by(now, view, desired, 2, GAP, requote_by)
    }

    #[test]
    fn by_replace_a_resting_order_off_its_price_is_modified_under_the_gap() {
        let r = RequoteBy::Replace;
        assert_eq!(
            by(T0 + GAP, resting(T0), Some(TWO_STEPS), r),
            Action::Modify
        );
        assert_eq!(
            by(T0 + GAP, resting(T0), Some(61_990_000_000), r),
            Action::Modify
        );
        // Inside the gap, or less than requote_steps off: hold.
        assert_eq!(
            by(T0 + GAP - 1, resting(T0), Some(TWO_STEPS), r),
            Action::Hold
        );
        assert_eq!(by(T0 + GAP, resting(T0), Some(ONE_STEP), r), Action::Hold);
        // No order desired: cancelled, under the same gap.
        assert_eq!(by(T0 + GAP, resting(T0), None, r), Action::Cancel);
        assert_eq!(by(T0 + 1, resting(T0), None, r), Action::Hold);
        // An idle side submits as by cancel.
        let fresh = SideView::Idle {
            last_action_ns: None,
            replace: false,
        };
        assert_eq!(by(T0, fresh, Some(P), r), Action::Submit);
    }

    #[test]
    fn a_side_whose_modify_is_unanswered_holds() {
        for requote_by in [RequoteBy::Cancel, RequoteBy::Replace] {
            for desired in [None, Some(P), Some(TWO_STEPS)] {
                assert_eq!(
                    by(T0 + 10 * GAP, SideView::Modifying, desired, requote_by),
                    Action::Hold
                );
            }
        }
    }

    /// 62.020 and 62.030: an ask at P + 8 and P + 10 steps.
    const ASK: i64 = 62_020_000_000;
    const ASK_UP: i64 = 62_030_000_000;
    const QTY: i64 = 150_000_000;

    fn resting_at(price: i64) -> SideView {
        SideView::Resting {
            price,
            last_action_ns: T0,
        }
    }

    fn plan_by(views: [SideView; 2], desired: [Option<(i64, i64)>; 2], filled: [i64; 2]) -> Plan {
        plan(T0 + GAP, views, desired, filled, 2, GAP, RequoteBy::Replace)
    }

    #[test]
    fn both_sides_off_at_one_decision_go_out_as_one_modify_and_no_cancel() {
        let p = plan_by(
            [resting_at(P), resting_at(ASK)],
            [Some((TWO_STEPS, QTY)), Some((ASK_UP, QTY))],
            [0, 0],
        );
        assert_eq!(p.actions, [Action::Modify, Action::Modify]);
        assert_eq!(
            p.replaces,
            vec![
                Replace {
                    side: 0,
                    price: TWO_STEPS,
                    quantity: QTY
                },
                Replace {
                    side: 1,
                    price: ASK_UP,
                    quantity: QTY
                },
            ]
        );
        // By cancel, the same decision is two cancels and no modify.
        let c = plan(
            T0 + GAP,
            [resting_at(P), resting_at(ASK)],
            [Some((TWO_STEPS, QTY)), Some((ASK_UP, QTY))],
            [0, 0],
            2,
            GAP,
            RequoteBy::Cancel,
        );
        assert_eq!(c.actions, [Action::Cancel, Action::Cancel]);
        assert!(c.replaces.is_empty());
    }

    #[test]
    fn one_side_off_goes_out_alone() {
        let p = plan_by(
            [resting_at(P), resting_at(ASK)],
            [Some((P, QTY)), Some((ASK_UP, QTY))],
            [0, 0],
        );
        assert_eq!(p.actions, [Action::Hold, Action::Modify]);
        assert_eq!(
            p.replaces,
            vec![Replace {
                side: 1,
                price: ASK_UP,
                quantity: QTY
            }]
        );
    }

    #[test]
    fn a_partly_filled_order_is_asked_its_fills_plus_the_desired_quantity() {
        // The bid has filled 0.05 of its order; 0.15 is desired.
        let p = plan_by(
            [resting_at(P), resting_at(ASK)],
            [Some((TWO_STEPS, QTY)), Some((ASK, QTY))],
            [50_000_000, 0],
        );
        assert_eq!(
            p.replaces,
            vec![Replace {
                side: 0,
                price: TWO_STEPS,
                quantity: 200_000_000
            }]
        );
    }

    #[test]
    fn a_second_decision_while_a_modify_is_unanswered_sends_nothing_for_that_side() {
        let p = plan_by(
            [SideView::Modifying, resting_at(ASK)],
            [Some((TWO_STEPS, QTY)), Some((ASK_UP, QTY))],
            [0, 0],
        );
        assert_eq!(p.actions, [Action::Hold, Action::Modify]);
        assert_eq!(p.replaces.len(), 1);
        assert_eq!(p.replaces[0].side, 1);
        let both = plan_by(
            [SideView::Modifying, SideView::Modifying],
            [Some((TWO_STEPS, QTY)), Some((ASK_UP, QTY))],
            [0, 0],
        );
        assert_eq!(both.actions, [Action::Hold, Action::Hold]);
        assert!(both.replaces.is_empty());
    }
}
