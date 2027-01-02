//! The ladder mode's lists: the list in flight and the resting ladder, fed
//! by the order events, and a decision's action (nothing, one mass cancel,
//! or a list and its trigger). A list is in flight from its send until each
//! of its orders has an answer; the resting ladder is the orders accepted
//! and not closed. README, "Ladder mode".

use std::collections::{HashMap, HashSet};

use nautilus_model::identifiers::ClientOrderId;

use crate::gate::Admit;
use crate::keep::Rests;
use crate::ladder::{Quote, ASK, BID};
use crate::ladder_mode::{out_of_reach_whole, quoted, Drawing};
use crate::stand::Stand;

/// What a list was sent from: where each side stood, the numbers' version,
/// the gate's admission, whether it has a bid and an ask, how many quotes of
/// each side its drawing took out as crossing the touch and as out of reach,
/// each side's capped budget, whether the balances that capped them were
/// behind a fill, and, under a `requote_taken`, each side's mark (nano-SOL).
/// Each pair is the bids' then the asks'.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sent {
    pub stands: [Option<Stand>; 2],
    pub version: u64,
    pub admit: Admit,
    pub quoted: [bool; 2],
    pub crossing: [usize; 2],
    pub too_far: [usize; 2],
    pub budgets: [i64; 2],
    pub behind: bool,
    pub mark: Option<[i64; 2]>,
}

/// How many of `quotes` are bids, and asks.
#[must_use]
pub fn by_side(quotes: &[Quote]) -> [usize; 2] {
    [BID, ASK].map(|side| quotes.iter().filter(|q| q.side == side).count())
}

impl Sent {
    /// The list of the drawing `d` of the numbers' `version` under the gate's
    /// `admit`, with no mark.
    #[must_use]
    pub fn of(d: &Drawing, version: u64, admit: Admit) -> Self {
        Self {
            stands: d.stands,
            version,
            admit,
            quoted: quoted(d),
            crossing: by_side(&d.crossing),
            too_far: by_side(&d.too_far),
            budgets: d.budgets,
            behind: d.behind,
            mark: None,
        }
    }

    /// The grid steps each side moved from this list to `stands`, up > 0
    /// ([`Stand::steps_to`]); 0 for a side that stood, or stands, nowhere.
    fn moved(&self, stands: &[Option<Stand>; 2]) -> [i64; 2] {
        [BID, ASK].map(|side| {
            let k = usize::from(side);
            let moved = |(from, to): (Stand, Stand)| from.steps_to(side, &to);
            self.stands[k].zip(stands[k]).map_or(0, moved)
        })
    }

    /// A side that has a quote in this list or in the drawing `d` moved `n`
    /// grid steps or more.
    fn moves(&self, d: &Drawing, n: u32) -> bool {
        let (quoted, moved) = (quoted(d), self.moved(&d.stands));
        (0..2).any(|k| (self.quoted[k] || quoted[k]) && moved[k].unsigned_abs() >= u64::from(n))
    }

    /// A side with a quote in `d` has fewer taken out, `now`, than the `then`
    /// of this list's drawing.
    fn lets_back(d: &Drawing, now: &[Quote], then: [usize; 2]) -> bool {
        let (quoted, now) = (quoted(d), by_side(now));
        (0..2).any(|k| quoted[k] && now[k] < then[k])
    }

    /// This list was drawn on balances behind a fill, and on `d`'s, which are
    /// not, a side at its limit has another budget: no move of the market
    /// would draw it again.
    fn balance_moves(&self, d: &Drawing) -> bool {
        let held = |k: usize| d.stands[k].is_some_and(|s| s.at_limit);
        self.behind && !d.behind && (0..2).any(|k| held(k) && d.budgets[k] != self.budgets[k])
    }

    /// The gate's `admit` takes a side out of this list, or lets one back:
    /// on a side whose answer is not this list's, the drawing `d` it left
    /// has a quote and this list none, or the reverse.
    fn gate_moves(&self, d: &Drawing, admit: Admit) -> bool {
        let [bid, ask] = quoted(d);
        (admit.bid != self.admit.bid && bid != self.quoted[0])
            || (admit.ask != self.admit.ask && ask != self.quoted[1])
    }
}

/// Why a list is sent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Trigger {
    NothingRests,
    Numbers,
    Centre,
    Gate,
    Over,
    Closed,
    Taken,
    Touch,
    Reach,
    Balance,
}

impl Trigger {
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NothingRests => "nothing_rests",
            Self::Numbers => "numbers",
            Self::Centre => "centre",
            Self::Gate => "gate",
            Self::Over => "over",
            Self::Closed => "closed",
            Self::Taken => "taken",
            Self::Touch => "touch",
            Self::Reach => "reach",
            Self::Balance => "balance",
        }
    }
}

/// How long after the last list or mass cancel a decision acts: `price_ns` for
/// a list by `centre`, `touch` or `reach`, `other_ns`, never more, for any other action;
/// and whether a side rests more than it may (`over`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hold {
    pub over: bool,
    pub price_ns: u64,
    pub other_ns: u64,
}

/// A decision's action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Act {
    None,
    MassCancel,
    Send(Trigger),
}

/// An order's close: refused by the venue, denied by the node, canceled,
/// filled in full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    Rejected,
    Denied,
    Canceled,
    Filled,
}

/// A list's answers once each of its orders has one: how many orders,
/// landed (accepted or filled), rejected, denied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Resolved {
    pub orders: usize,
    pub landed: usize,
    pub rejected: usize,
    pub denied: usize,
}

impl Resolved {
    /// An order of the list landed.
    #[must_use]
    pub fn landed_any(&self) -> bool {
        self.landed > 0
    }

    /// Every order of the list was refused (rejected or denied).
    #[must_use]
    pub fn refusal(&self) -> bool {
        self.rejected + self.denied == self.orders
    }

    /// Every order of the list was denied.
    #[must_use]
    pub fn all_denied(&self) -> bool {
        self.denied == self.orders
    }
}

/// An order's answer as a list counts it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Got {
    Landed,
    Rejected,
    Denied,
    Canceled,
}

/// One order of the list in flight: its side, its sent price, its answer.
#[derive(Debug)]
struct Member {
    side: u8,
    price: i64,
    got: Option<Got>,
}

/// What happened to a ladder since its list was sent: an order of it closed or
/// a fill was booked, of any order (`closed`); an order of it closed by no fill
/// (`canceled`); and the quantity taken from its own orders, the bids' then the
/// asks' (nano-SOL).
#[derive(Clone, Copy, Debug, Default)]
struct Since {
    closed: bool,
    canceled: bool,
    taken: [i64; 2],
}

/// The list in flight: when it was sent and from what, its orders, the
/// resting orders it takes off (until it lands), and what happened since it was
/// sent. A resting order it does not take off stays: it is the list's too.
#[derive(Debug)]
struct InFlight {
    sent_ns: u64,
    sent: Sent,
    orders: HashMap<ClientOrderId, Member>,
    replaced: HashSet<ClientOrderId>,
    since: Since,
}

/// The lists of the ladder mode.
#[derive(Debug, Default)]
pub struct ListState {
    in_flight: Option<InFlight>,
    /// The resting ladder: side and price of each order accepted and not
    /// closed.
    resting: HashMap<ClientOrderId, (u8, i64)>,
    /// The resting orders a mass cancel sent since their acceptance covers.
    covered: HashSet<ClientOrderId>,
    /// The list the resting ladder came from.
    ladder_of: Option<Sent>,
    /// What happened since the resting ladder's list was sent.
    since: Since,
    /// The last list or mass cancel sent.
    last_action_ns: Option<u64>,
    /// The last mass cancel was not sent (its transaction was identical to
    /// one already signed), and no list landed since.
    mass_cancel_unsent: bool,
    /// The last list resolved with no order landed.
    refused_last: bool,
}

impl ListState {
    /// The action at `now_ns` for the drawing `d` of the numbers' `version`
    /// and the gate's `admit`: none while a list is in flight or within
    /// `hold` of the last list or mass cancel; for an empty drawing, one
    /// mass cancel when a resting order is uncovered, unless it only waits
    /// ([`ListState::waits`]); else a list when nothing rests, when the version
    /// differs from the resting ladder's list's, when a side with a quote
    /// stands `requote_steps` or more grid steps (at that list's step) from
    /// where it stood in it, when the admission takes a side out of it or lets one back
    /// ([`Sent::gate_moves`]), when an order of the resting ladder closed or a
    /// fill was booked since that list was sent, when the drawing takes out
    /// fewer quotes of a side it quotes as crossing, or as out of reach, than
    /// that list's did, or when the balances have caught up with a fill that
    /// list was drawn behind and a side at its limit has another budget, in
    /// that order. When that list has a mark, the closes and fills are read
    /// otherwise: a list when a side rests more than it may,
    /// when an order closed by no fill, or when a side's mark is reached
    /// ([`ListState::mark_reached`]).
    #[must_use]
    pub fn act(
        &self,
        now_ns: u64,
        d: &Drawing,
        version: u64,
        admit: Admit,
        requote_steps: u32,
        hold: Hold,
    ) -> Act {
        if self.in_flight.is_some() || self.within_gap(now_ns, hold.other_ns) {
            return Act::None;
        }
        if d.quotes.is_empty() {
            return if self.uncovered() && !self.waits(d, version, hold.over) {
                Act::MassCancel
            } else {
                Act::None
            };
        }
        let Some(l) = self.ladder_of.filter(|_| !self.resting.is_empty()) else {
            return Act::Send(Trigger::NothingRests);
        };
        let price = !self.within_gap(now_ns, hold.price_ns);
        let closed = match l.mark {
            Some(_) => self.since.canceled,
            None => self.since.closed,
        };
        if version != l.version {
            Act::Send(Trigger::Numbers)
        } else if price && l.moves(d, requote_steps) {
            Act::Send(Trigger::Centre)
        } else if l.gate_moves(d, admit) {
            Act::Send(Trigger::Gate)
        } else if l.mark.is_some() && hold.over {
            Act::Send(Trigger::Over)
        } else if closed {
            Act::Send(Trigger::Closed)
        } else if l.mark.is_some_and(|mark| self.mark_reached(mark)) {
            Act::Send(Trigger::Taken)
        } else if price && Sent::lets_back(d, &d.crossing, l.crossing) {
            Act::Send(Trigger::Touch)
        } else if price && Sent::lets_back(d, &d.too_far, l.too_far) {
            Act::Send(Trigger::Reach)
        } else if l.balance_moves(d) {
            Act::Send(Trigger::Balance)
        } else {
            Act::None
        }
    }

    /// What rests stays on the book under the empty drawing `d` of the
    /// numbers' `version`: it is that version's, no side of it rests more than
    /// it may (`over`), and each side of it has its quotes out of reach.
    fn waits(&self, d: &Drawing, version: u64, over: bool) -> bool {
        let out = out_of_reach_whole(d);
        !over
            && self.ladder_of.is_some_and(|l| l.version == version)
            && [BID, ASK]
                .into_iter()
                .all(|side| out[usize::from(side)] || !self.rests_on(side))
    }

    /// An order of the resting ladder rests on `side`.
    #[must_use]
    pub fn rests_on(&self, side: u8) -> bool {
        self.resting.values().any(|(s, _)| *s == side)
    }

    /// A side of the resting ladder something was taken from has given its
    /// `mark` or more, or has no order left.
    fn mark_reached(&self, mark: [i64; 2]) -> bool {
        [BID, ASK].into_iter().any(|side| {
            let k = usize::from(side);
            let taken = self.since.taken[k];
            taken > 0 && (taken >= mark[k] || !self.rests_on(side))
        })
    }

    /// Since the last list that landed (none: no list did), the bids' then the
    /// asks': the grid steps moved to `stands`, up > 0, and the quantity taken
    /// from that list's orders (nano-SOL).
    #[must_use]
    pub fn since_last(&self, stands: &[Option<Stand>; 2]) -> Option<([i64; 2], [i64; 2])> {
        self.ladder_of.map(|l| (l.moved(stands), self.since.taken))
    }

    /// The list of `orders` sent at `now_ns` from `sent`: in flight, each
    /// order unanswered, taking off the resting ladder: all of it, or, of
    /// `take_off`, those orders alone, every other one staying.
    pub fn sent(
        &mut self,
        now_ns: u64,
        orders: &[(ClientOrderId, Quote)],
        sent: Sent,
        take_off: Option<&[ClientOrderId]>,
    ) {
        self.in_flight = Some(InFlight {
            sent_ns: now_ns,
            sent,
            orders: orders
                .iter()
                .map(|(id, q)| {
                    let member = Member {
                        side: q.side,
                        price: q.price,
                        got: None,
                    };
                    (*id, member)
                })
                .collect(),
            replaced: match take_off {
                Some(ids) => ids.iter().copied().collect(),
                None => self.resting.keys().copied().collect(),
            },
            since: Since::default(),
        });
        self.last_action_ns = Some(now_ns);
    }

    /// The resting ladder is already the one drawn from `sent`: it counts as
    /// that list's, landed, with nothing sent.
    pub fn stands(&mut self, sent: Sent) {
        self.ladder_of = Some(sent);
        self.since = Since::default();
    }

    /// The resting orders, bids then asks, nearest first, `left` each one's
    /// quantity left (nano-SOL).
    #[must_use]
    pub fn orders(&self, left: impl Fn(&ClientOrderId) -> i64) -> Vec<Rests> {
        let mut orders: Vec<Rests> = self
            .resting
            .iter()
            .map(|(id, (side, price))| Rests {
                id: *id,
                side: *side,
                price: *price,
                left: left(id),
            })
            .collect();
        let away = |r: &Rests| if r.side == BID { -r.price } else { r.price };
        orders.sort_by_key(|r| (r.side, away(r), r.id));
        orders
    }

    /// A list may leave orders of the resting ladder on the book: those
    /// orders are `open`, the ones the node holds open on the instrument, no
    /// mass cancel covers one or was left unsent, and the last list landed.
    #[must_use]
    pub fn may_keep(&self, open: &HashSet<ClientOrderId>) -> bool {
        !self.refused_last
            && !self.mass_cancel_unsent
            && self.covered.is_empty()
            && self.resting.len() == open.len()
            && self.resting.keys().all(|id| open.contains(id))
    }

    /// A fill of `qty` (nano-SOL) was booked, of the order `id`, partial or
    /// whole. It counts as a close, for the list in flight when there is one,
    /// whoever owns `id`; and as taken from the list `id` is an order of, the
    /// one in flight or the resting ladder's, from none when it is of neither.
    /// An order that stays under the list in flight is of both: the list in
    /// flight's count is in force once it lands, else the resting ladder's.
    /// `Some` when that list (of both, the one in flight) has a mark: the
    /// side, what is taken from it so far, its mark.
    pub fn fill_booked(&mut self, id: &ClientOrderId, qty: i64) -> Option<(u8, i64, i64)> {
        match self.in_flight.as_mut() {
            Some(f) => f.since.closed = true,
            None => self.since.closed = true,
        }
        let rests = self.resting.get(id).map(|(side, _)| *side);
        let new = self.in_flight.as_mut().and_then(|f| {
            let side = match (f.orders.get(id), rests) {
                (Some(m), _) => m.side,
                (None, Some(side)) if !f.replaced.contains(id) => {
                    let taken = &mut self.since.taken[usize::from(side)];
                    *taken = taken.saturating_add(qty);
                    side
                }
                _ => return None,
            };
            Some((side, f.sent.mark, &mut f.since))
        });
        let (side, mark, since) = match new {
            Some(new) => new,
            None => (rests?, self.ladder_of?.mark, &mut self.since),
        };
        let k = usize::from(side);
        since.taken[k] = since.taken[k].saturating_add(qty);
        mark.map(|m| (side, since.taken[k], m[k]))
    }

    /// The list's call failed: no list in flight.
    pub fn unsent(&mut self) {
        self.in_flight = None;
    }

    /// A mass cancel sent at `now_ns`: it covers every resting order.
    pub fn mass_cancel_sent(&mut self, now_ns: u64) {
        self.covered.extend(self.resting.keys().copied());
        self.last_action_ns = Some(now_ns);
        self.mass_cancel_unsent = false;
    }

    /// A cancel of `id` refused because its transaction is identical to one
    /// already signed. When a mass cancel covers `id`, the last one was not
    /// sent: its orders stay covered, by the one already signed, and another
    /// is due, since that one may have been refused, or have landed before
    /// these orders did.
    pub fn cancel_unsent(&mut self, id: &ClientOrderId) {
        self.mass_cancel_unsent |= self.is_covered(id);
    }

    /// The last mass cancel was not sent, and no list landed since.
    #[must_use]
    pub fn mass_cancel_unsent(&self) -> bool {
        self.mass_cancel_unsent
    }

    /// A refused cancel of `id`. When `id` rests and a mass cancel covers
    /// it, that mass cancel is refused: no resting order is covered any
    /// more, and `true` (the mass cancel's first refusal); else `false`.
    pub fn cancel_refused(&mut self, id: &ClientOrderId) -> bool {
        if !(self.resting.contains_key(id) && self.covered.contains(id)) {
            return false;
        }
        self.covered.clear();
        true
    }

    /// `id` rests and a mass cancel sent since its acceptance covers it.
    #[must_use]
    pub fn is_covered(&self, id: &ClientOrderId) -> bool {
        self.resting.contains_key(id) && self.covered.contains(id)
    }

    /// While a suspension holds: a mass cancel is due at `now_ns` when no
    /// list is in flight and a resting order is uncovered, and, after a mass
    /// cancel refused or not sent (`refused`), `gap_ns` has passed since the
    /// last list or mass cancel.
    #[must_use]
    pub fn stray_mass_cancel_due(&self, now_ns: u64, gap_ns: u64, refused: bool) -> bool {
        self.in_flight.is_none()
            && self.uncovered()
            && !(refused && self.within_gap(now_ns, gap_ns))
    }

    /// What the resting orders trade when filled whole, `leaves` each one's
    /// quantity left (nano-SOL): the bids' price · quantity in 10⁻⁶ USDC,
    /// rounded down, and the asks' quantity in nano-SOL.
    #[must_use]
    pub fn rests(&self, leaves: impl Fn(&ClientOrderId) -> i64) -> [i64; 2] {
        let (mut bids, mut asks) = (0_i128, 0_i128);
        for (id, (side, price)) in &self.resting {
            let qty = i128::from(leaves(id));
            if *side == BID {
                bids += i128::from(*price) * qty;
            } else {
                asks += qty;
            }
        }
        [bids / 1_000_000_000_000, asks].map(|v| i64::try_from(v).unwrap_or(i64::MAX))
    }

    /// The quantity that rests on each side, the bids then the asks, `leaves`
    /// each order's quantity left (nano-SOL).
    #[must_use]
    pub fn sizes(&self, leaves: impl Fn(&ClientOrderId) -> i64) -> [i64; 2] {
        [BID, ASK].map(|k| {
            let of = self.resting.iter().filter(|(_, (side, _))| *side == k);
            of.map(|(id, _)| leaves(id)).sum()
        })
    }

    /// The hold [`ListState::act`] takes for the drawing `d` of the numbers'
    /// `version` under the gate's `admit`: `in_force_ns` while a ladder of
    /// that version rests, the gate moves no side of it
    /// ([`Sent::gate_moves`]), none rests more than it may (`over`), and `d`
    /// has a quote; else the lesser of it and `config_ns`, the config's. When
    /// that ladder's list has a mark, only `price_ns` is ever more than that
    /// lesser one.
    #[must_use]
    pub fn hold(
        &self,
        d: &Drawing,
        version: u64,
        admit: Admit,
        over: bool,
        config_ns: u64,
        in_force_ns: u64,
    ) -> Hold {
        let rests = self.ladder_of.filter(|_| !self.resting.is_empty());
        let same = rests.is_some_and(|l| l.version == version && !l.gate_moves(d, admit));
        let least = config_ns.min(in_force_ns);
        let price_ns = if same && !over && !d.quotes.is_empty() {
            in_force_ns
        } else {
            least
        };
        let marked = rests.is_some_and(|l| l.mark.is_some());
        Hold {
            over,
            price_ns,
            other_ns: if marked { least } else { price_ns },
        }
    }

    /// `now_ns` is within `gap_ns` of the last list or mass cancel sent.
    fn within_gap(&self, now_ns: u64, gap_ns: u64) -> bool {
        self.last_action_ns
            .is_some_and(|last| now_ns.saturating_sub(last) < gap_ns)
    }

    /// `id` accepted at `price` (none: its sent price). An order of the list
    /// in flight rests, and at the list's first acceptance the orders it
    /// takes off leave the resting ladder; a resting order's price is
    /// updated. `Some` when this answer resolves the list.
    pub fn accepted(&mut self, id: &ClientOrderId, price: Option<i64>) -> Option<Resolved> {
        if let Some(m) = self.unanswered(id) {
            let rests = (m.side, price.unwrap_or(m.price));
            m.got = Some(Got::Landed);
            self.landed();
            self.resting.insert(*id, rests);
            return self.resolve();
        }
        if let (Some(p), Some(r)) = (price, self.resting.get_mut(id)) {
            r.1 = p;
        }
        None
    }

    /// A resting order's price, `price`.
    pub fn updated(&mut self, id: &ClientOrderId, price: i64) {
        if let Some(r) = self.resting.get_mut(id) {
            r.1 = price;
        }
    }

    /// `id` closed `how`. An unanswered order of the list in flight takes
    /// it as its answer (filled: landed, and closed); a resting order leaves
    /// the resting ladder, which counts as a close. `Some` when this answer
    /// resolves the list.
    pub fn closed(&mut self, id: &ClientOrderId, how: Answer) -> Option<Resolved> {
        if let Some(m) = self.unanswered(id) {
            m.got = Some(match how {
                Answer::Rejected => Got::Rejected,
                Answer::Denied => Got::Denied,
                Answer::Canceled => Got::Canceled,
                Answer::Filled => Got::Landed,
            });
            if how == Answer::Filled {
                self.landed();
                if let Some(f) = self.in_flight.as_mut() {
                    f.since.closed = true;
                }
            }
            return self.resolve();
        }
        if self.resting.remove(id).is_some() {
            self.covered.remove(id);
            let canceled = how != Answer::Filled;
            self.since.closed = true;
            self.since.canceled |= canceled;
            if let Some(f) = self.in_flight.as_mut() {
                if !f.replaced.contains(id) {
                    f.since.closed = true;
                    f.since.canceled |= canceled;
                }
            }
        }
        None
    }

    /// `id` is an order of the list in flight or of the resting ladder.
    #[must_use]
    pub fn owns(&self, id: &ClientOrderId) -> bool {
        self.resting.contains_key(id)
            || self
                .in_flight
                .as_ref()
                .is_some_and(|f| f.orders.contains_key(id))
    }

    /// While a list is in flight: when it was sent, its orders, how many
    /// have an answer.
    #[must_use]
    pub fn waiting(&self) -> Option<(u64, usize, usize)> {
        self.in_flight.as_ref().map(|f| {
            let answered = f.orders.values().filter(|m| m.got.is_some()).count();
            (f.sent_ns, f.orders.len(), answered)
        })
    }

    /// The list in flight when an order of it landed and an order of it has
    /// no answer: its orders, how many have an answer.
    #[must_use]
    pub fn part_landed(&self) -> Option<(usize, usize)> {
        let f = self.in_flight.as_ref()?;
        let landed = f.orders.values().any(|m| m.got == Some(Got::Landed));
        let answered = f.orders.values().filter(|m| m.got.is_some()).count();
        (landed && answered < f.orders.len()).then_some((f.orders.len(), answered))
    }

    /// The nearest price of `side` at which an order rests, the highest bid
    /// or the lowest ask, and what every order resting at it has left in all,
    /// `left` each one's quantity left (nano-SOL).
    #[must_use]
    pub fn nearest(&self, side: u8, left: impl Fn(&ClientOrderId) -> i64) -> Option<(i64, i64)> {
        let of = || self.resting.iter().filter(|(_, (s, _))| *s == side);
        let prices = of().map(|(_, (_, p))| *p);
        let price = if side == BID {
            prices.max()
        } else {
            prices.min()
        }?;
        let at = of().filter(|(_, (_, p))| *p == price);
        let total = at.fold(0_i64, |sum, (id, _)| sum.saturating_add(left(id)));
        Some((price, total))
    }

    /// A resting order that no mass cancel since its acceptance covers, or
    /// any when the last mass cancel was not sent.
    #[must_use]
    pub fn uncovered(&self) -> bool {
        let open = |id| self.mass_cancel_unsent || !self.covered.contains(id);
        self.resting.keys().any(open)
    }

    /// How many orders rest.
    #[must_use]
    pub fn resting(&self) -> usize {
        self.resting.len()
    }

    /// Dry-run: `quotes` sent at `now_ns` from `sent`, accepted whole at
    /// once (ids `DRY-1`, `DRY-2`, …).
    pub fn assume_rested(&mut self, now_ns: u64, quotes: &[Quote], sent: Sent) {
        self.resting = quotes
            .iter()
            .enumerate()
            .map(|(k, q)| {
                let id = ClientOrderId::from(format!("DRY-{}", k + 1).as_str());
                (id, (q.side, q.price))
            })
            .collect();
        self.covered.clear();
        self.ladder_of = Some(sent);
        self.since = Since::default();
        self.last_action_ns = Some(now_ns);
    }

    /// Dry-run: a mass cancel sent at `now_ns`, answered at once.
    pub fn assume_canceled(&mut self, now_ns: u64) {
        self.resting.clear();
        self.covered.clear();
        self.last_action_ns = Some(now_ns);
    }

    /// `id`'s member of the list in flight when it has no answer yet.
    fn unanswered(&mut self, id: &ClientOrderId) -> Option<&mut Member> {
        self.in_flight
            .as_mut()
            .and_then(|f| f.orders.get_mut(id))
            .filter(|m| m.got.is_none())
    }

    /// The list in flight landed: the orders it takes off leave the resting
    /// ladder (the venue took them off), once.
    fn landed(&mut self) {
        self.mass_cancel_unsent = false;
        if let Some(f) = self.in_flight.as_mut() {
            for id in f.replaced.drain() {
                self.resting.remove(&id);
                self.covered.remove(&id);
            }
        }
    }

    /// The list in flight once each of its orders has an answer: no longer
    /// in flight; when an order landed, the resting ladder is the list's and
    /// what is counted is what happened since its send; else the closes since
    /// its send are added to those counted.
    fn resolve(&mut self) -> Option<Resolved> {
        if !self
            .in_flight
            .as_ref()?
            .orders
            .values()
            .all(|m| m.got.is_some())
        {
            return None;
        }
        let f = self.in_flight.take()?;
        let count = |got: Got| f.orders.values().filter(|m| m.got == Some(got)).count();
        let r = Resolved {
            orders: f.orders.len(),
            landed: count(Got::Landed),
            rejected: count(Got::Rejected),
            denied: count(Got::Denied),
        };
        self.refused_last = !r.landed_any();
        if r.landed_any() {
            self.ladder_of = Some(f.sent);
            self.since = f.since;
        } else {
            self.since.closed |= f.since.closed;
        }
        Some(r)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ladder_mode::withhold;

    const STEP: i64 = 5_000_000;
    const T0: u64 = 1_000_000_000_000;
    const S: u64 = 1_000_000_000;
    /// The action gap of the tests: 2 s.
    const GAP: u64 = 2 * S;
    /// [`GAP`] for every action, no side over.
    const HOLD: Hold = Hold {
        over: false,
        price_ns: GAP,
        other_ns: GAP,
    };
    const BOTH: Admit = Admit {
        bid: true,
        ask: true,
    };
    /// The centre of [`S0`].
    const C0: i64 = 59_340_000_000;
    const S0: Sent = Sent {
        stands: stood(C0, STEP),
        version: 0,
        admit: BOTH,
        quoted: [true, true],
        crossing: [0; 2],
        too_far: [0; 2],
        budgets: [0; 2],
        behind: false,
        mark: None,
    };

    /// Both sides at `centre` on `step`.
    const fn stood(centre: i64, step: i64) -> [Option<Stand>; 2] {
        let stand = Stand {
            centre,
            step,
            nearest: 0,
            at_limit: false,
        };
        [Some(stand); 2]
    }

    fn id(text: &str) -> ClientOrderId {
        ClientOrderId::from(text)
    }

    /// Three bids and three asks around 59.34.
    fn quotes() -> Vec<Quote> {
        [
            (BID, 59_335_000_000),
            (BID, 59_330_000_000),
            (BID, 59_325_000_000),
            (ASK, 59_345_000_000),
            (ASK, 59_350_000_000),
            (ASK, 59_355_000_000),
        ]
        .map(|(side, price)| Quote {
            side,
            price,
            size: 20_000_000,
        })
        .to_vec()
    }

    /// List `n`: ids `L<n>-1` to `L<n>-6` over [`quotes`].
    fn list(n: u32) -> Vec<(ClientOrderId, Quote)> {
        quotes()
            .into_iter()
            .enumerate()
            .map(|(k, q)| (id(&format!("L{n}-{}", k + 1)), q))
            .collect()
    }

    fn ids(n: u32) -> Vec<ClientOrderId> {
        list(n).into_iter().map(|(id, _)| id).collect()
    }

    /// A drawing of [`quotes`] around `centre`.
    fn drawing(centre: i64) -> Drawing {
        Drawing {
            centre,
            step: STEP,
            stands: stood(centre, STEP),
            quotes: quotes(),
            ..Drawing::default()
        }
    }

    /// What `admit` leaves of `d`.
    fn left(d: &Drawing, admit: Admit) -> Drawing {
        let mut d = d.clone();
        withhold(&mut d, admit);
        d
    }

    /// Each order of list `n` accepted at its price: the last call's
    /// answer.
    fn land(s: &mut ListState, n: u32) -> Option<Resolved> {
        ids(n).iter().map(|i| s.accepted(i, None)).last().flatten()
    }

    /// A state resting list 1, sent at `T0` from `S0`.
    fn resting_list_1() -> ListState {
        let mut s = ListState::default();
        s.sent(T0, &list(1), S0, None);
        assert!(land(&mut s, 1).is_some_and(|r| r.landed_any()));
        s
    }

    /// `s.act` at `now` on a drawing around `centre`, version 0, both sides
    /// admitted, 2 steps, the gap.
    fn act_at(s: &ListState, now: u64, centre: i64) -> Act {
        s.act(now, &drawing(centre), 0, BOTH, 2, HOLD)
    }

    #[test]
    fn nothing_is_sent_while_a_list_is_in_flight_or_inside_the_gap() {
        let mut s = ListState::default();
        s.sent(T0, &list(1), S0, None);
        let far = C0 + 3 * STEP;
        assert_eq!(act_at(&s, T0 + 10 * S, far), Act::None);
        assert_eq!(
            s.act(T0 + 10 * S, &drawing(far), 1, BOTH, 2, HOLD),
            Act::None
        );
        assert!(land(&mut s, 1).is_some_and(|r| r.landed_any()));
        assert_eq!(act_at(&s, T0 + GAP - 1, far), Act::None);
        assert_eq!(act_at(&s, T0 + GAP, far), Act::Send(Trigger::Centre));
    }

    #[test]
    fn the_gap_in_force_holds_only_a_redraw_of_a_resting_ladder_of_the_same_version_and_admission()
    {
        let mut s = resting_list_1();
        let full = drawing(C0);
        // Without a mark the gap is the same for every action.
        let held = |h: Hold| {
            assert_eq!(h.price_ns, h.other_ns);
            h.price_ns
        };
        let gap = |s: &ListState, d: &Drawing, version: u64, admit: Admit| {
            held(s.hold(&left(d, admit), version, admit, false, GAP, 10 * GAP))
        };
        assert_eq!(gap(&s, &full, S0.version, BOTH), 10 * GAP);
        // More rests than may.
        let over = s.hold(&full, S0.version, BOTH, true, GAP, 10 * GAP);
        assert_eq!((over.over, held(over)), (true, GAP));
        assert_eq!(gap(&s, &full, S0.version + 1, BOTH), GAP);
        assert_eq!(gap(&s, &Drawing::default(), S0.version, BOTH), GAP);
        let only_ask = Admit {
            bid: false,
            ask: true,
        };
        assert_eq!(gap(&s, &full, S0.version, only_ask), GAP);
        // A gap in force under the config's holds every action.
        let short = GAP / 10;
        for admit in [BOTH, only_ask] {
            let h = s.hold(&left(&full, admit), S0.version, admit, false, GAP, short);
            assert_eq!(held(h), short);
        }
        assert_eq!(gap(&ListState::default(), &full, S0.version, BOTH), GAP);
        // A mass cancel took the ladder off: nothing rests.
        s.mass_cancel_sent(T0 + 10 * S);
        for i in ids(1) {
            s.closed(&i, Answer::Canceled);
        }
        assert_eq!(s.resting(), 0);
        assert_eq!(gap(&s, &full, S0.version, BOTH), GAP);
    }

    #[test]
    fn what_rests_is_the_bids_usdc_and_the_asks_sol_by_what_each_has_left() {
        assert_eq!(ListState::default().rests(|_| 1), [0, 0]);
        let mut s = ListState::default();
        let quote = |side, price| Quote {
            side,
            price,
            size: 1,
        };
        let orders: Vec<(ClientOrderId, Quote)> = [
            (BID, 76_000_000_000),
            (BID, 75_999_999_999),
            (ASK, 77_000_000_000),
        ]
        .into_iter()
        .zip(1..)
        .map(|((side, price), k)| {
            (
                ClientOrderId::from(format!("R-{k}").as_str()),
                quote(side, price),
            )
        })
        .collect();
        s.sent(T0, &orders, S0, None);
        for (id, _) in &orders {
            s.accepted(id, None);
        }
        // 0.02 SOL left of each order but the second bid, 0.01 of that one.
        let left = |id: &ClientOrderId| {
            if *id == orders[1].0 {
                10_000_000
            } else {
                20_000_000
            }
        };
        // 1.52 + 0.75999999999 USDC, rounded down.
        assert_eq!(s.rests(left), [2_279_999, 20_000_000]);
    }

    #[test]
    fn the_sizes_are_what_each_side_has_left() {
        let s = resting_list_1();
        assert_eq!(s.sizes(|_| 20_000_000), [60_000_000, 60_000_000]);
        let bid = ids(1)[0];
        assert_eq!(s.sizes(|i| if *i == bid { 5 } else { 0 }), [5, 0]);
    }

    #[test]
    fn an_empty_drawing_mass_cancels_once_what_rests() {
        let mut s = resting_list_1();
        let empty = Drawing {
            stands: stood(C0, STEP),
            step: STEP,
            ..Drawing::default()
        };
        let at = |s: &ListState, now: u64| s.act(now, &empty, 0, BOTH, 2, HOLD);
        assert_eq!(at(&s, T0 + 10 * S), Act::MassCancel);
        s.mass_cancel_sent(T0 + 10 * S);
        assert_eq!(at(&s, T0 + 20 * S), Act::None);
        // A later list landed: its orders are not covered.
        s.sent(T0 + 30 * S, &list(2), S0, None);
        assert!(land(&mut s, 2).is_some_and(|r| r.landed_any()));
        assert_eq!(at(&s, T0 + 40 * S), Act::MassCancel);
        // Nothing rests: nothing to cancel.
        let mut none = ListState::default();
        assert_eq!(at(&none, T0), Act::None);
        none.mass_cancel_sent(T0);
        assert_eq!(at(&none, T0 + 10 * S), Act::None);
    }

    #[test]
    fn the_triggers_fire_in_the_design_s_order() {
        let now = T0 + 10 * S;
        assert_eq!(
            act_at(&ListState::default(), now, C0),
            Act::Send(Trigger::NothingRests)
        );
        let mut s = resting_list_1();
        // 59.350 is index 11 870 on 0.005, 59.34 is 11 868.
        assert_eq!(act_at(&s, now, 59_350_000_000), Act::Send(Trigger::Centre));
        assert_eq!(act_at(&s, now, 59_345_000_000), Act::None);
        let at = |s: &ListState, centre: i64, version: u64, admit: Admit| {
            s.act(now, &left(&drawing(centre), admit), version, admit, 2, HOLD)
        };
        let only_ask = Admit {
            bid: false,
            ask: true,
        };
        assert_eq!(at(&s, C0, 1, BOTH), Act::Send(Trigger::Numbers));
        assert_eq!(at(&s, C0, 0, only_ask), Act::Send(Trigger::Gate));
        assert_eq!(at(&s, C0, 0, BOTH), Act::None);
        // An order of the resting ladder filled whole.
        assert_eq!(s.closed(&id("L1-1"), Answer::Filled), None);
        assert_eq!(at(&s, C0, 0, BOTH), Act::Send(Trigger::Closed));
        // Each trigger before the next. New numbers first: a new limit moves
        // its side too.
        let up = 59_350_000_000;
        assert_eq!(at(&s, up, 1, only_ask), Act::Send(Trigger::Numbers));
        assert_eq!(at(&s, up, 0, only_ask), Act::Send(Trigger::Centre));
        assert_eq!(at(&s, C0, 0, only_ask), Act::Send(Trigger::Gate));
        let names = [
            Trigger::NothingRests,
            Trigger::Numbers,
            Trigger::Centre,
            Trigger::Gate,
            Trigger::Over,
            Trigger::Closed,
            Trigger::Taken,
            Trigger::Touch,
            Trigger::Reach,
        ]
        .map(Trigger::as_str);
        assert_eq!(
            names,
            [
                "nothing_rests",
                "numbers",
                "centre",
                "gate",
                "over",
                "closed",
                "taken",
                "touch",
                "reach"
            ]
        );
    }

    /// The gate's answer on a side with no quote takes nothing out and lets
    /// nothing back: no list, and the gap in force. It is not that side's
    /// answer later: a side that has quotes again shows none of them under
    /// an answer that withholds it.
    #[test]
    fn a_gate_answer_that_leaves_the_quotes_as_they_rest_sends_no_list() {
        let now = T0 + 10 * S;
        let no_bids = |centre: i64| Drawing {
            quotes: quotes().into_iter().filter(|q| q.side == ASK).collect(),
            ..drawing(centre)
        };
        let only_ask = Admit {
            bid: false,
            ask: true,
        };
        let asks = |n: u32| list(n)[3..].to_vec();
        let mut s = ListState::default();
        let from = Sent {
            quoted: [false, true],
            ..S0
        };
        s.sent(T0, &asks(1), from, None);
        for (id, _) in asks(1) {
            s.accepted(&id, None);
        }
        let at = |s: &ListState, d: &Drawing, admit: Admit| {
            let d = left(d, admit);
            let gap = s.hold(&d, 0, admit, false, GAP, 5 * GAP).price_ns;
            (s.act(now, &d, 0, admit, 2, HOLD), gap)
        };
        let hold = (Act::None, 5 * GAP);
        let send = (Act::Send(Trigger::Gate), GAP);
        assert_eq!(at(&s, &no_bids(C0), only_ask), hold);
        assert_eq!(at(&s, &no_bids(C0), BOTH), hold);
        // The bids are back, and withheld: what rests is what is left.
        assert_eq!(at(&s, &drawing(C0), only_ask), hold);

        // A list sent under the answer that withheld them: the answer that
        // lets them back sends one, unless there is none.
        let from = Sent {
            admit: only_ask,
            ..from
        };
        s.sent(T0, &asks(2), from, None);
        for (id, _) in asks(2) {
            s.accepted(&id, None);
        }
        assert_eq!(at(&s, &drawing(C0), only_ask), hold);
        assert_eq!(at(&s, &drawing(C0), BOTH), send);
        assert_eq!(at(&s, &no_bids(C0), BOTH), hold);

        // Resting bids are taken off, whether or not the drawing has any.
        let s = resting_list_1();
        assert_eq!(at(&s, &drawing(C0), only_ask), send);
        assert_eq!(at(&s, &no_bids(C0), only_ask), send);
    }

    #[test]
    fn a_drawing_taking_out_fewer_quotes_as_crossing_than_the_resting_list_s_sends_a_list() {
        let now = T0 + 10 * S;
        let crossing = |n: usize| Drawing {
            crossing: quotes()[..n].to_vec(),
            ..drawing(C0)
        };
        let at = |s: &ListState, n: usize| s.act(now, &crossing(n), 0, BOTH, 2, HOLD);
        let mut s = ListState::default();
        s.sent(
            T0,
            &list(1),
            Sent {
                crossing: [2, 0],
                ..S0
            },
            None,
        );
        assert!(land(&mut s, 1).is_some_and(|r| r.landed_any()));
        assert_eq!(at(&s, 2), Act::None);
        assert_eq!(at(&s, 3), Act::None);
        assert_eq!(at(&s, 1), Act::Send(Trigger::Touch));
        assert_eq!(at(&s, 0), Act::Send(Trigger::Touch));
        // Last of the triggers.
        assert_eq!(s.closed(&id("L1-1"), Answer::Filled), None);
        assert_eq!(at(&s, 0), Act::Send(Trigger::Closed));
        // Dry-run's list carries it too.
        let mut dry = ListState::default();
        dry.assume_rested(
            T0,
            &quotes(),
            Sent {
                crossing: [1, 0],
                ..S0
            },
        );
        assert_eq!(at(&dry, 1), Act::None);
        assert_eq!(at(&dry, 0), Act::Send(Trigger::Touch));
    }

    /// `side` alone: held at its limit by `stand`, its three quotes, `out` of
    /// them, the farthest, out of reach.
    fn one_side(side: u8, centre: i64, out: usize) -> Drawing {
        let mine: Vec<Quote> = quotes().into_iter().filter(|q| q.side == side).collect();
        let (near, far) = mine.split_at(mine.len() - out);
        let mut stands = [None; 2];
        stands[usize::from(side)] = stood(centre, STEP)[0];
        Drawing {
            centre,
            step: STEP,
            stands,
            quotes: near.to_vec(),
            too_far: far.to_vec(),
            ..Drawing::default()
        }
    }

    /// A state resting `d`'s quotes, sent at `T0` under version 0.
    fn resting_side(d: &Drawing) -> ListState {
        let mut s = ListState::default();
        let orders: Vec<(ClientOrderId, Quote)> = list(1)
            .into_iter()
            .filter(|(_, q)| d.quotes.contains(q))
            .collect();
        s.sent(T0, &orders, Sent::of(d, 0, BOTH), None);
        for (id, _) in &orders {
            s.accepted(id, None);
        }
        assert_eq!(s.resting(), orders.len());
        s
    }

    #[test]
    fn what_rests_waits_while_every_quote_of_its_side_is_out_of_reach() {
        let now = T0 + 10 * S;
        let over = Hold { over: true, ..HOLD };
        for side in [BID, ASK] {
            let s = resting_side(&one_side(side, C0, 0));
            let out = one_side(side, C0, 3);
            let act = |d: &Drawing, version, hold| s.act(now, d, version, BOTH, 2, hold);
            assert_eq!(act(&out, 0, HOLD), Act::None, "{side}");
            // A new version, a side over what it may rest, a side the gate
            // withholds, a drawing with nothing out of reach: taken off.
            assert_eq!(act(&out, 1, HOLD), Act::MassCancel, "{side}");
            assert_eq!(act(&out, 0, over), Act::MassCancel, "{side}");
            let none = Admit {
                bid: false,
                ask: false,
            };
            assert_eq!(act(&left(&out, none), 0, HOLD), Act::MassCancel, "{side}");
            assert_eq!(act(&Drawing::default(), 0, HOLD), Act::MassCancel, "{side}");
            // The other side's quotes out of reach hold nothing of this one.
            let other = one_side(1 - side, C0, 3);
            assert_eq!(act(&other, 0, HOLD), Act::MassCancel, "{side}");
            // Nothing rests: nothing to take off, no list either.
            let idle = ListState::default();
            assert_eq!(idle.act(now, &out, 0, BOTH, 2, HOLD), Act::None, "{side}");
        }
    }

    #[test]
    fn a_drawing_with_fewer_quotes_out_of_reach_than_the_resting_list_s_sends_a_list() {
        let now = T0 + 10 * S;
        for side in [BID, ASK] {
            let s = resting_side(&one_side(side, C0, 2));
            let at = |now: u64, out: usize, hold: Hold| {
                s.act(now, &one_side(side, C0, out), 0, BOTH, 2, hold)
            };
            assert_eq!(at(now, 2, HOLD), Act::None, "{side}");
            assert_eq!(at(now, 1, HOLD), Act::Send(Trigger::Reach), "{side}");
            // A price: it waits for the gap in force.
            let long = Hold {
                price_ns: 20 * S,
                ..HOLD
            };
            assert_eq!(at(now, 1, long), Act::None, "{side}");
            assert_eq!(at(T0 + 20 * S, 1, long), Act::Send(Trigger::Reach));
        }
    }

    /// [`one_side`] of the bids and of the asks together.
    fn two_sides(out: [usize; 2]) -> Drawing {
        let [b, a] = [BID, ASK].map(|side| one_side(side, C0, out[usize::from(side)]));
        Drawing {
            stands: [b.stands[0], a.stands[1]],
            quotes: [b.quotes, a.quotes].concat(),
            too_far: [b.too_far, a.too_far].concat(),
            ..b
        }
    }

    #[test]
    fn what_one_side_takes_out_hides_nothing_the_other_lets_back() {
        let now = T0 + 10 * S;
        let none = Admit {
            bid: false,
            ask: false,
        };
        for (l, d) in [([0, 3], [3, 0]), ([3, 0], [0, 3]), ([1, 2], [3, 1])] {
            let s = resting_side(&two_sides(l));
            let out = two_sides(d);
            let act = |d: &Drawing| s.act(now, d, 0, BOTH, 2, HOLD);
            assert_eq!(act(&out), Act::Send(Trigger::Reach), "{l:?} {d:?}");
            // The same quotes, taken out as crossing the touch.
            let crossing = |d: Drawing| Drawing {
                crossing: d.too_far,
                too_far: Vec::new(),
                ..d
            };
            let s = resting_side(&crossing(two_sides(l)));
            let act = s.act(now, &crossing(out), 0, BOTH, 2, HOLD);
            assert_eq!(act, Act::Send(Trigger::Touch), "{l:?} {d:?}");
        }
        // A side with nothing to send lets nothing back: the bids, all out of
        // reach, then withheld.
        let s = resting_side(&two_sides([3, 0]));
        let only_ask = Admit { ask: true, ..none };
        let d = left(&two_sides([3, 0]), only_ask);
        assert_eq!(s.act(now, &d, 0, only_ask, 2, HOLD), Act::None);
    }

    #[test]
    fn a_side_with_no_quote_in_the_list_nor_in_the_drawing_moves_no_ladder() {
        let now = T0 + 10 * S;
        for side in [BID, ASK] {
            let (k, other) = (usize::from(side), usize::from(1 - side));
            // Both sides stand; the other has no quote, its budget 0.
            let alone = |moved: i64| {
                let mut d = one_side(side, C0, 0);
                d.stands[other] = stood(C0 + moved * STEP, STEP)[0];
                d
            };
            let s = resting_side(&alone(0));
            let act = |d: &Drawing| s.act(now, d, 0, BOTH, 2, HOLD);
            for moved in [-9, 9] {
                assert_eq!(act(&alone(moved)), Act::None, "{side} {moved}");
                // It has a quote now: it moves the ladder.
                let mut back = alone(moved);
                back.quotes = quotes();
                assert_eq!(act(&back), Act::Send(Trigger::Centre), "{side} {moved}");
                // Its own side's quotes gone, the side still moves it: what
                // rests is to come off.
                let mut gone = alone(0);
                gone.stands[k] = stood(C0 + moved * STEP, STEP)[0];
                gone.quotes = one_side(1 - side, C0, 0).quotes;
                assert_eq!(act(&gone), Act::Send(Trigger::Centre), "{side} {moved}");
            }
        }
    }

    #[test]
    fn a_side_at_its_limit_is_drawn_again_once_the_balance_has_its_fill() {
        let now = T0 + 10 * S;
        for side in [BID, ASK] {
            let k = usize::from(side);
            let at = |budget: i64, behind: bool, at_limit: bool| {
                let mut d = one_side(side, C0, 0);
                d.stands[k] = d.stands[k].map(|s| Stand { at_limit, ..s });
                d.budgets[k] = budget;
                Drawing { behind, ..d }
            };
            let s = resting_side(&at(5, true, true));
            let act = |d: &Drawing| s.act(now, d, 0, BOTH, 2, HOLD);
            assert_eq!(act(&at(7, false, true)), Act::Send(Trigger::Balance));
            assert_eq!(act(&at(3, false, true)), Act::Send(Trigger::Balance));
            // Still behind; the same budget; a side the market's next move
            // draws again.
            assert_eq!(act(&at(7, true, true)), Act::None, "{side}");
            assert_eq!(act(&at(5, false, true)), Act::None, "{side}");
            assert_eq!(act(&at(7, false, false)), Act::None, "{side}");
            // The list was not behind: what changed the balance since is a fill
            // the mark counts, or no fill.
            let s = resting_side(&at(5, false, true));
            let act = s.act(now, &at(7, false, true), 0, BOTH, 2, HOLD);
            assert_eq!(act, Act::None, "{side}");
        }
    }

    #[test]
    fn only_a_side_that_quotes_moves_a_ladder() {
        let now = T0 + 10 * S;
        for side in [BID, ASK] {
            let s = resting_side(&one_side(side, C0, 0));
            let at = |centre: i64, other: i64| {
                let mut d = one_side(side, centre, 0);
                d.stands[usize::from(1 - side)] = stood(other, STEP)[0];
                s.act(now, &d, 0, BOTH, 2, HOLD)
            };
            assert_eq!(at(C0, C0 + 9 * STEP), Act::None, "{side}");
            assert_eq!(at(C0 + 2 * STEP, C0), Act::Send(Trigger::Centre));
            assert_eq!(at(C0 - 2 * STEP, C0), Act::Send(Trigger::Centre));
        }
    }

    #[test]
    fn the_centre_trigger_counts_steps_at_the_last_sent_centre_s_step() {
        let resting_from = |centre: i64, step: i64| {
            let mut s = ListState::default();
            let sent = Sent {
                stands: stood(centre, step),
                ..S0
            };
            s.sent(T0, &list(1), sent, None);
            assert!(land(&mut s, 1).is_some());
            s
        };
        let now = T0 + 10 * S;
        // On 0.002: 49.999 is index 24 999, 50.003 is 25 001, 50.0005 is
        // 25 000.
        let s = resting_from(49_999_000_000, 2_000_000);
        assert_eq!(act_at(&s, now, 50_003_000_000), Act::Send(Trigger::Centre));
        assert_eq!(act_at(&s, now, 50_000_500_000), Act::None);
        // On 0.005: 50.004 is index 10 000, 49.996 is 9 999, 49.994 is 9 998.
        let s = resting_from(50_004_000_000, 5_000_000);
        assert_eq!(act_at(&s, now, 49_996_000_000), Act::None);
        assert_eq!(act_at(&s, now, 49_994_000_000), Act::Send(Trigger::Centre));
    }

    #[test]
    fn a_refused_list_is_one_refusal_and_a_denied_one_gives_its_transaction_back() {
        let answers = |how: Answer| {
            let mut s = ListState::default();
            s.sent(T0, &list(1), S0, None);
            ids(1)
                .iter()
                .map(|i| s.closed(i, how))
                .collect::<Vec<Option<Resolved>>>()
        };
        let rejected = answers(Answer::Rejected);
        assert_eq!(rejected[..5], [None; 5]);
        let r = rejected[5].expect("resolved");
        assert_eq!(
            r,
            Resolved {
                orders: 6,
                landed: 0,
                rejected: 6,
                denied: 0
            }
        );
        assert!(r.refusal() && !r.all_denied() && !r.landed_any());
        let denied = answers(Answer::Denied);
        assert_eq!(denied[..5], [None; 5]);
        let r = denied[5].expect("resolved");
        assert!(r.refusal() && r.all_denied() && !r.landed_any());
        // One order accepted.
        let mut s = ListState::default();
        s.sent(T0, &list(1), S0, None);
        let all = ids(1);
        assert_eq!(s.accepted(&all[0], None), None);
        for i in &all[1..5] {
            assert_eq!(s.closed(i, Answer::Rejected), None);
        }
        let r = s.closed(&all[5], Answer::Rejected).expect("resolved");
        assert!(r.landed_any() && !r.refusal() && !r.all_denied());
        // An expired list: neither landed nor refused.
        let canceled = answers(Answer::Canceled);
        let r = canceled[5].expect("resolved");
        assert!(!r.landed_any() && !r.refusal());
    }

    #[test]
    fn a_refused_list_leaves_the_triggers_on_the_resting_ladder() {
        let mut s = resting_list_1();
        let moved = C0 + 2 * STEP;
        assert_eq!(act_at(&s, T0 + 10 * S, moved), Act::Send(Trigger::Centre));
        s.sent(
            T0 + 10 * S,
            &list(2),
            Sent {
                stands: stood(moved, STEP),
                ..S0
            },
            None,
        );
        let last = ids(2)
            .iter()
            .map(|i| s.closed(i, Answer::Rejected))
            .last()
            .flatten();
        assert!(last.is_some_and(|r| r.refusal()));
        assert_eq!(act_at(&s, T0 + 20 * S, moved), Act::Send(Trigger::Centre));
        assert!(ids(1).iter().all(|i| s.owns(i)));
        assert!(ids(2).iter().all(|i| !s.owns(i)));
        assert_eq!(s.resting(), 6);
    }

    #[test]
    fn the_new_list_takes_the_old_ladder_off_and_its_cancels_trigger_nothing() {
        let moved = C0 + 2 * STEP;
        let b = Sent {
            stands: stood(moved, STEP),
            ..S0
        };
        // The old ladder's cancels before the new list's acceptances.
        let mut s = resting_list_1();
        s.sent(T0 + 10 * S, &list(2), b, None);
        for i in &ids(1) {
            assert!(s.owns(i));
            assert_eq!(s.closed(i, Answer::Canceled), None);
        }
        assert!(land(&mut s, 2).is_some_and(|r| r.landed_any()));
        assert_eq!(s.resting(), 6);
        assert_eq!(act_at(&s, T0 + 20 * S, moved), Act::None);
        // A late close of an old order is no longer the state's.
        assert_eq!(s.closed(&id("L1-2"), Answer::Filled), None);
        assert!(!s.owns(&id("L1-2")));
        // An order of the new ladder filled whole.
        assert_eq!(s.closed(&id("L2-1"), Answer::Filled), None);
        assert_eq!(act_at(&s, T0 + 20 * S, moved), Act::Send(Trigger::Closed));
        // The old ladder taken off at the new list's first acceptance, its
        // cancels after.
        let mut s = resting_list_1();
        s.sent(T0 + 10 * S, &list(2), b, None);
        assert_eq!(s.accepted(&id("L2-1"), None), None);
        assert_eq!(s.resting(), 1);
        assert!(ids(1).iter().all(|i| !s.owns(i)));
        for i in &ids(1) {
            assert_eq!(s.closed(i, Answer::Canceled), None);
        }
        assert!(land(&mut s, 2).is_some_and(|r| r.landed_any()));
        assert_eq!(s.resting(), 6);
        assert_eq!(act_at(&s, T0 + 20 * S, moved), Act::None);
    }

    /// List 2 sent at the centre of list 1, which rests: the list is sent at
    /// `T0 + 10 s`, and `before_landing` runs before it lands whole.
    fn list_2_lands_after(before_landing: impl FnOnce(&mut ListState)) -> ListState {
        let mut s = resting_list_1();
        s.sent(T0 + 10 * S, &list(2), S0, None);
        before_landing(&mut s);
        assert!(land(&mut s, 2).is_some_and(|r| r.landed_any()));
        assert_eq!(s.resting(), 6);
        s
    }

    #[test]
    fn a_fill_of_the_replaced_ladder_before_the_list_lands_redraws() {
        let s = list_2_lands_after(|s| {
            // The quoter books the fill, then the order closes; the venue
            // takes the others off.
            assert_eq!(s.fill_booked(&id("L1-1"), 20_000_000), None);
            assert_eq!(s.closed(&id("L1-1"), Answer::Filled), None);
            for i in &ids(1)[1..] {
                assert_eq!(s.closed(i, Answer::Canceled), None);
            }
        });
        assert_eq!(act_at(&s, T0 + 10 * S + GAP - 1, C0), Act::None);
        assert_eq!(
            act_at(&s, T0 + 10 * S + GAP, C0),
            Act::Send(Trigger::Closed)
        );
    }

    #[test]
    fn a_partial_fill_of_the_replaced_ladder_before_the_list_lands_redraws() {
        let s = list_2_lands_after(|s| {
            assert_eq!(s.fill_booked(&id("L1-1"), 5_000_000), None);
        });
        assert_eq!(
            act_at(&s, T0 + 10 * S + GAP, C0),
            Act::Send(Trigger::Closed)
        );
    }

    #[test]
    fn a_fill_booked_with_no_list_in_flight_redraws_whoever_owns_the_order() {
        let mut s = list_2_lands_after(|_| {});
        let now = T0 + 10 * S + GAP;
        assert_eq!(act_at(&s, now, C0), Act::None);
        // A late fill of an order of list 1, which no longer rests.
        assert!(!s.owns(&id("L1-1")));
        assert_eq!(s.fill_booked(&id("L1-1"), 20_000_000), None);
        assert_eq!(s.closed(&id("L1-1"), Answer::Filled), None);
        assert_eq!(act_at(&s, now, C0), Act::Send(Trigger::Closed));
    }

    /// One order, 0.02 SOL, and a half: the mark of each side.
    const MARK: [i64; 2] = [30_000_000, 30_000_000];

    /// A state resting list 1, sent at `T0` from `S0` with `mark`.
    fn marked_list_1(mark: [i64; 2]) -> ListState {
        let from = Sent {
            mark: Some(mark),
            ..S0
        };
        let mut s = ListState::default();
        s.sent(T0, &list(1), from, None);
        assert!(land(&mut s, 1).is_some_and(|r| r.landed_any()));
        s
    }

    /// `qty` taken from `i`, the last of it when `whole`.
    fn take(s: &mut ListState, i: &str, qty: i64, whole: bool) -> Option<(u8, i64, i64)> {
        let counted = s.fill_booked(&id(i), qty);
        if whole {
            assert_eq!(s.closed(&id(i), Answer::Filled), None);
        }
        counted
    }

    #[test]
    fn under_a_mark_fills_place_nothing_until_a_side_s_own_add_up_to_it() {
        let now = T0 + 10 * S;
        let mut s = marked_list_1(MARK);
        assert_eq!(act_at(&s, now, C0), Act::None);
        // An ask filled whole, another in part, one unit short of the mark.
        let one = take(&mut s, "L1-4", 20_000_000, true);
        assert_eq!(one, Some((ASK, 20_000_000, 30_000_000)));
        assert_eq!(act_at(&s, now, C0), Act::None);
        take(&mut s, "L1-6", 9_999_999, false);
        // What the bids give is the bids'.
        let bid = take(&mut s, "L1-1", 20_000_000, true);
        assert_eq!(bid, Some((BID, 20_000_000, 30_000_000)));
        assert_eq!(act_at(&s, now, C0), Act::None);
        take(&mut s, "L1-6", 1, false);
        assert_eq!(act_at(&s, now, C0), Act::Send(Trigger::Taken));
        assert_eq!(
            s.since_last(&stood(C0 - 3 * STEP, STEP)),
            Some(([-3, -3], [20_000_000, 30_000_000]))
        );
        assert_eq!(ListState::default().since_last(&stood(C0, STEP)), None);
    }

    #[test]
    fn a_mark_of_0_is_any_fill_and_a_side_with_no_order_left_has_reached_its_mark() {
        let now = T0 + 10 * S;
        let mut s = marked_list_1([0, 0]);
        assert_eq!(act_at(&s, now, C0), Act::None);
        take(&mut s, "L1-4", 1, false);
        assert_eq!(act_at(&s, now, C0), Act::Send(Trigger::Taken));

        // The three asks gone, under a mark of more than they were.
        let mut s = marked_list_1([80_000_000; 2]);
        take(&mut s, "L1-4", 20_000_000, true);
        take(&mut s, "L1-5", 20_000_000, true);
        assert_eq!(act_at(&s, now, C0), Act::None);
        take(&mut s, "L1-6", 20_000_000, true);
        assert_eq!(act_at(&s, now, C0), Act::Send(Trigger::Taken));

        // A side that had no order has nothing taken from it.
        let mut s = ListState::default();
        let from = Sent {
            quoted: [false, true],
            mark: Some([0, 30_000_000]),
            ..S0
        };
        let asks = list(1)[3..].to_vec();
        s.sent(T0, &asks, from, None);
        for (i, _) in &asks {
            s.accepted(i, None);
        }
        assert_eq!(act_at(&s, now, C0), Act::None);
    }

    #[test]
    fn under_a_mark_an_order_closed_by_no_fill_sends_a_list() {
        let mut s = marked_list_1(MARK);
        assert_eq!(s.closed(&id("L1-5"), Answer::Canceled), None);
        let now = T0 + 10 * S;
        assert_eq!(act_at(&s, now, C0), Act::Send(Trigger::Closed));
    }

    #[test]
    fn a_fill_counts_for_the_list_its_order_is_of() {
        let marked = Sent {
            mark: Some(MARK),
            ..S0
        };
        let now = T0 + 30 * S;
        let taken = |s: &ListState| s.since_last(&stood(C0, STEP)).map(|(_, taken)| taken);
        // List 2 in flight: a fill of list 1's order, then one of its own,
        // booked before its order is accepted.
        let mut s = marked_list_1(MARK);
        s.sent(T0 + 10 * S, &list(2), marked, None);
        assert_eq!(
            take(&mut s, "L1-4", 20_000_000, true),
            Some((ASK, 20_000_000, 30_000_000))
        );
        assert_eq!(
            take(&mut s, "L2-4", 5_000_000, false),
            Some((ASK, 5_000_000, 30_000_000))
        );
        assert_eq!(taken(&s), Some([0, 20_000_000]));
        for i in &ids(1)[..3] {
            assert_eq!(s.closed(i, Answer::Canceled), None);
        }
        assert!(land(&mut s, 2).is_some_and(|r| r.landed_any()));
        assert_eq!(taken(&s), Some([0, 5_000_000]));
        // The cancels of the ladder it replaced send nothing.
        assert_eq!(act_at(&s, now, C0), Act::None);
        // A late fill of list 1 counts for none.
        assert_eq!(take(&mut s, "L1-5", 20_000_000, false), None);
        assert_eq!(taken(&s), Some([0, 5_000_000]));
        assert_eq!(act_at(&s, now, C0), Act::None);

        // List 2 refused whole: what was taken from list 1 stays counted.
        let mut s = marked_list_1(MARK);
        take(&mut s, "L1-4", 15_000_000, false);
        s.sent(T0 + 10 * S, &list(2), marked, None);
        take(&mut s, "L1-4", 5_000_000, true);
        for i in &ids(2) {
            s.closed(i, Answer::Rejected);
        }
        assert_eq!(taken(&s), Some([0, 20_000_000]));
        assert_eq!(act_at(&s, now, C0), Act::None);
        take(&mut s, "L1-5", 10_000_000, false);
        assert_eq!(act_at(&s, now, C0), Act::Send(Trigger::Taken));
    }

    #[test]
    fn under_a_mark_the_gap_in_force_holds_the_price_s_triggers_alone() {
        let far = C0 + 3 * STEP;
        let day = 86_400 * S;
        let full = drawing(C0);
        let hold = |s: &ListState, over: bool| s.hold(&full, 0, BOTH, over, GAP, day);
        let act = |s: &ListState, at: u64, d: &Drawing, version: u64, over: bool| {
            s.act(at, d, version, BOTH, 2, hold(s, over))
        };
        let mut s = marked_list_1(MARK);
        let (soon, late) = (T0 + GAP, T0 + day);
        assert_eq!(
            hold(&s, false),
            Hold {
                over: false,
                price_ns: day,
                other_ns: GAP
            }
        );
        // The price moved, or the touch gave quotes back: after the day.
        let mut crossed = marked_list_1(MARK);
        crossed.ladder_of = crossed.ladder_of.map(|l| Sent {
            crossing: [1, 0],
            ..l
        });
        assert_eq!(act(&s, late - 1, &drawing(far), 0, false), Act::None);
        assert_eq!(act(&crossed, late - 1, &full, 0, false), Act::None);
        assert_eq!(
            act(&s, late, &drawing(far), 0, false),
            Act::Send(Trigger::Centre)
        );
        assert_eq!(
            act(&crossed, late, &full, 0, false),
            Act::Send(Trigger::Touch)
        );
        // The others after the config's gap: a side that rests more than it
        // may, new numbers, the mark.
        assert_eq!(act(&s, soon - 1, &full, 0, true), Act::None);
        assert_eq!(act(&s, soon, &full, 0, true), Act::Send(Trigger::Over));
        assert_eq!(act(&s, soon, &full, 1, false), Act::Send(Trigger::Numbers));
        take(&mut s, "L1-4", 20_000_000, true);
        assert_eq!(act(&s, soon, &drawing(far), 0, false), Act::None);
        take(&mut s, "L1-5", 10_000_000, false);
        assert_eq!(act(&s, soon - 1, &full, 0, false), Act::None);
        assert_eq!(act(&s, soon, &full, 0, false), Act::Send(Trigger::Taken));
        // Without a mark, a side over is no trigger of its own.
        let s = resting_list_1();
        assert_eq!(act(&s, soon, &full, 0, true), Act::None);
    }

    #[test]
    fn a_list_that_lands_after_a_mass_cancel_rests_uncovered() {
        let mut s = ListState::default();
        s.sent(T0, &list(1), S0, None);
        s.mass_cancel_sent(T0 + S);
        assert!(!s.uncovered());
        assert!(land(&mut s, 1).is_some());
        assert!(s.uncovered());
        s.mass_cancel_sent(T0 + 2 * S);
        assert!(!s.uncovered());
        assert_eq!(s.covered.len(), 6);
        assert_eq!(s.closed(&id("L1-3"), Answer::Filled), None);
        assert_eq!(s.resting(), 5);
        assert_eq!(s.covered.len(), 5);
        assert!(!s.uncovered());
    }

    #[test]
    fn a_refused_mass_cancel_uncovers_the_resting_ladder_at_its_first_refusal() {
        let mut s = resting_list_1();
        let all = ids(1);
        // Nothing covered: no refusal of a mass cancel.
        assert!(!s.cancel_refused(&all[0]));
        s.mass_cancel_sent(T0 + 10 * S);
        assert!(!s.uncovered());
        assert!(all.iter().all(|i| s.is_covered(i)));
        // One refusal per order: the first is the mass cancel's refusal.
        assert!(s.cancel_refused(&all[0]));
        assert!(s.uncovered());
        assert!(all.iter().all(|i| !s.is_covered(i)));
        for i in &all[1..] {
            assert!(!s.cancel_refused(i));
        }
        assert!(!s.cancel_refused(&id("X-1")));
        assert_eq!(s.resting(), 6);
        // An empty drawing sends it again, after the gap.
        let empty = Drawing {
            stands: stood(C0, STEP),
            step: STEP,
            ..Drawing::default()
        };
        let at = |s: &ListState, now: u64| s.act(now, &empty, 0, BOTH, 2, HOLD);
        assert_eq!(at(&s, T0 + 10 * S + GAP - 1), Act::None);
        assert_eq!(at(&s, T0 + 10 * S + GAP), Act::MassCancel);
        // Sent again and refused again: one more.
        s.mass_cancel_sent(T0 + 20 * S);
        assert!(s.cancel_refused(&all[3]));
        assert!(s.uncovered());
    }

    #[test]
    fn a_stray_mass_cancel_waits_the_gap_only_after_a_refused_one() {
        let mut s = resting_list_1();
        // List 1 sent at T0 rests uncovered.
        assert!(s.stray_mass_cancel_due(T0 + 1, GAP, false));
        assert!(!s.stray_mass_cancel_due(T0 + GAP - 1, GAP, true));
        assert!(s.stray_mass_cancel_due(T0 + GAP, GAP, true));
        // Covered: none.
        s.mass_cancel_sent(T0 + 10 * S);
        assert!(!s.stray_mass_cancel_due(T0 + 20 * S, GAP, false));
        assert!(!s.stray_mass_cancel_due(T0 + 20 * S, GAP, true));
        // Refused: again, no sooner than the gap after it was sent.
        assert!(s.cancel_refused(&ids(1)[0]));
        assert!(!s.stray_mass_cancel_due(T0 + 10 * S + GAP - 1, GAP, true));
        assert!(s.stray_mass_cancel_due(T0 + 10 * S + GAP, GAP, true));
        // A list in flight: none.
        s.sent(T0 + 30 * S, &list(2), S0, None);
        assert!(!s.stray_mass_cancel_due(T0 + 40 * S, GAP, false));
        assert!(!s.stray_mass_cancel_due(T0 + 40 * S, GAP, true));
    }

    #[test]
    fn a_list_waits_from_its_send_until_every_order_has_an_answer() {
        let mut s = ListState::default();
        assert_eq!(s.waiting(), None);
        s.sent(T0, &list(1), S0, None);
        assert_eq!(s.waiting(), Some((T0, 6, 0)));
        let all = ids(1);
        assert_eq!(s.accepted(&all[0], None), None);
        assert_eq!(s.closed(&all[1], Answer::Rejected), None);
        assert_eq!(s.closed(&all[2], Answer::Canceled), None);
        assert_eq!(s.waiting(), Some((T0, 6, 3)));
        // A second answer of one order is no answer.
        assert_eq!(s.accepted(&all[0], None), None);
        assert_eq!(s.waiting(), Some((T0, 6, 3)));
        for i in &all[3..] {
            s.accepted(i, None);
        }
        assert_eq!(s.waiting(), None);
        // A failed call: no list in flight.
        s.sent(T0 + 10 * S, &list(2), S0, None);
        s.unsent();
        assert_eq!(s.waiting(), None);
        assert!(ids(2).iter().all(|i| !s.owns(i)));
    }

    #[test]
    fn a_list_landed_in_part_has_an_order_landed_and_an_order_unanswered() {
        let mut s = ListState::default();
        assert_eq!(s.part_landed(), None);
        s.sent(T0, &list(1), S0, None);
        assert_eq!(s.part_landed(), None);
        let all = ids(1);
        // Answers but no landing: not in part.
        assert_eq!(s.closed(&all[0], Answer::Rejected), None);
        assert_eq!(s.part_landed(), None);
        assert_eq!(s.accepted(&all[1], None), None);
        assert_eq!(s.part_landed(), Some((6, 2)));
        // Filled whole is a landing too.
        let mut f = ListState::default();
        f.sent(T0, &list(1), S0, None);
        assert_eq!(f.closed(&all[2], Answer::Filled), None);
        assert_eq!(f.part_landed(), Some((6, 1)));
        // Every order answered: resolved, nothing in flight.
        for i in &all[2..5] {
            assert_eq!(s.accepted(i, None), None);
        }
        assert_eq!(s.part_landed(), Some((6, 5)));
        assert!(s.accepted(&all[5], None).is_some());
        assert_eq!(s.part_landed(), None);
    }

    #[test]
    fn the_nearest_resting_quote_of_each_side() {
        let left = |i: &ClientOrderId| match i.as_str() {
            "L1-1" => 5,
            "L1-5" => i64::MAX,
            _ => 7,
        };
        let mut s = ListState::default();
        assert_eq!((s.nearest(BID, left), s.nearest(ASK, left)), (None, None));
        s.sent(T0, &list(1), S0, None);
        // In flight: nothing rests.
        assert_eq!(s.nearest(BID, left), None);
        let all = ids(1);
        // An order accepted at another price than sent.
        s.accepted(&all[0], Some(59_320_000_000));
        for i in &all[1..] {
            s.accepted(i, None);
        }
        assert_eq!(s.nearest(BID, left), Some((59_330_000_000, 7)));
        assert_eq!(s.nearest(ASK, left), Some((59_345_000_000, 7)));
        s.updated(&all[2], 59_336_000_000);
        s.updated(&all[3], 59_360_000_000);
        assert_eq!(s.nearest(BID, left), Some((59_336_000_000, 7)));
        assert_eq!(s.nearest(ASK, left), Some((59_350_000_000, i64::MAX)));
        // Two orders at one price: both are the ladder's quote there.
        s.updated(&all[0], 59_336_000_000);
        s.updated(&all[5], 59_350_000_000);
        assert_eq!(s.nearest(BID, left), Some((59_336_000_000, 12)));
        assert_eq!(s.nearest(ASK, left), Some((59_350_000_000, i64::MAX)));
    }

    #[test]
    fn a_mass_cancel_not_sent_is_due_again_after_the_gap() {
        let mut s = resting_list_1();
        let at = T0 + 10 * S;
        s.mass_cancel_sent(at);
        // An order the mass cancel does not cover says nothing of it.
        s.cancel_unsent(&id("X-1"));
        assert!(!s.mass_cancel_unsent());
        s.cancel_unsent(&ids(1)[0]);
        assert!(s.mass_cancel_unsent());
        assert!(s.is_covered(&ids(1)[0]));
        assert!(!s.stray_mass_cancel_due(at + GAP - 1, GAP, s.mass_cancel_unsent()));
        assert!(s.stray_mass_cancel_due(at + GAP, GAP, s.mass_cancel_unsent()));
        // Sent: nothing more is due.
        s.mass_cancel_sent(at + GAP);
        assert!(!s.stray_mass_cancel_due(at + 10 * GAP, GAP, s.mass_cancel_unsent()));
    }

    #[test]
    fn a_list_that_lands_after_a_mass_cancel_not_sent_is_due_one_at_once() {
        let mut s = resting_list_1();
        let at = T0 + 10 * S;
        s.sent(at, &list(2), S0, None);
        s.mass_cancel_sent(at + 1);
        s.cancel_unsent(&ids(1)[0]);
        assert!(land(&mut s, 2).is_some_and(|r| r.landed_any()));
        assert!(s.stray_mass_cancel_due(at + 2, GAP, s.mass_cancel_unsent()));
    }

    #[test]
    fn a_refusal_after_a_mass_cancel_not_sent_counts_once() {
        let mut s = resting_list_1();
        s.mass_cancel_sent(T0 + 10 * S);
        s.mass_cancel_sent(T0 + 11 * S);
        for i in &ids(1) {
            s.cancel_unsent(i);
        }
        // The first one's own refusal, after the second was not sent.
        let counted = ids(1).iter().filter(|i| s.cancel_refused(i)).count();
        assert_eq!(counted, 1);
        assert!(s.uncovered());
    }

    /// List 1 rests under a mark of 0.03 SOL a side; list 2 is sent at
    /// `T0 + 10 s`: it takes off the two far bids and places its own.
    fn part_of_list_1_under_list_2() -> ListState {
        let mut s = marked_list_1([30_000_000; 2]);
        let sent = Sent {
            mark: Some([40_000_000; 2]),
            ..S0
        };
        let off = [id("L1-2"), id("L1-3")];
        s.sent(T0 + 10 * S, &list(2)[1..3], sent, Some(&off));
        s
    }

    #[test]
    fn an_order_a_list_does_not_take_off_stays_and_is_the_list_s() {
        let mut s = part_of_list_1_under_list_2();
        assert_eq!(s.accepted(&id("L2-2"), None), None);
        assert!(s
            .accepted(&id("L2-3"), None)
            .is_some_and(|r| r.landed_any()));
        assert_eq!(s.resting(), 6);
        for stays in ["L1-1", "L1-4", "L1-5", "L1-6", "L2-2", "L2-3"] {
            assert!(s.owns(&id(stays)), "{stays}");
        }
        // The cancels of those taken off change nothing.
        for off in ["L1-2", "L1-3"] {
            assert!(!s.owns(&id(off)), "{off}");
            assert_eq!(s.closed(&id(off), Answer::Canceled), None);
        }
        assert_eq!(act_at(&s, T0 + 20 * S, C0), Act::None);
        // One that stays closed by no fill: a list.
        s.closed(&id("L1-5"), Answer::Canceled);
        assert_eq!(act_at(&s, T0 + 20 * S, C0), Act::Send(Trigger::Closed));
    }

    #[test]
    fn a_fill_of_an_order_that_stays_counts_for_the_ladder_that_rests_in_the_end() {
        const HALF: i64 = 10_000_000;
        let taken = |s: &ListState| s.since_last(&stood(C0, STEP)).map(|(_, taken)| taken);
        // Before the send: list 1's alone.
        let mut before = marked_list_1([30_000_000; 2]);
        assert_eq!(
            before.fill_booked(&id("L1-4"), HALF),
            Some((ASK, HALF, 30_000_000))
        );
        // In flight: of both, the line list 2's.
        let mut s = part_of_list_1_under_list_2();
        assert_eq!(
            s.fill_booked(&id("L1-4"), HALF),
            Some((ASK, HALF, 40_000_000))
        );
        // One it takes off: list 1's alone.
        assert_eq!(
            s.fill_booked(&id("L1-2"), HALF),
            Some((BID, HALF, 30_000_000))
        );
        assert_eq!(taken(&s), Some([HALF, HALF]));
        // List 2 lands: what was taken from the order that stays is its own.
        s.accepted(&id("L2-2"), None);
        s.accepted(&id("L2-3"), None);
        assert_eq!(taken(&s), Some([0, HALF]));
        // Refused whole: list 1's count holds both.
        let mut s = part_of_list_1_under_list_2();
        s.fill_booked(&id("L1-4"), HALF);
        s.fill_booked(&id("L1-2"), HALF);
        s.closed(&id("L2-2"), Answer::Rejected);
        s.closed(&id("L2-3"), Answer::Rejected);
        assert_eq!(s.resting(), 6);
        assert_eq!(taken(&s), Some([HALF, HALF]));
    }

    #[test]
    fn a_list_may_keep_orders_unless_what_rests_is_in_doubt() {
        let open: HashSet<ClientOrderId> = ids(1).into_iter().collect();
        assert!(resting_list_1().may_keep(&open));
        // The node holds one more open, or another one.
        let mut more = open.clone();
        more.insert(id("STRAY"));
        assert!(!resting_list_1().may_keep(&more));
        more.remove(&id("L1-1"));
        assert!(!resting_list_1().may_keep(&more));
        // A mass cancel covers what rests, or was not sent.
        let mut s = resting_list_1();
        s.mass_cancel_sent(T0 + 10 * S);
        assert!(!s.may_keep(&open));
        s.cancel_unsent(&id("L1-1"));
        s.cancel_refused(&id("L1-1"));
        assert!(s.mass_cancel_unsent() && !s.may_keep(&open));
        // The last list was refused, until one lands.
        let mut s = resting_list_1();
        s.sent(T0 + 10 * S, &list(2), S0, None);
        for i in &ids(2) {
            s.closed(i, Answer::Rejected);
        }
        assert!(!s.may_keep(&open));
        s.sent(T0 + 20 * S, &list(3), S0, None);
        assert!(land(&mut s, 3).is_some_and(|r| r.landed_any()));
        assert!(s.may_keep(&ids(3).into_iter().collect()));
    }

    #[test]
    fn a_ladder_that_stands_is_the_new_list_s_with_nothing_counted() {
        let mut s = marked_list_1([30_000_000; 2]);
        s.fill_booked(&id("L1-4"), 10_000_000);
        let moved = C0 + 2 * STEP;
        assert_eq!(act_at(&s, T0 + 10 * S, moved), Act::Send(Trigger::Centre));
        s.stands(Sent {
            stands: stood(moved, STEP),
            mark: Some([20_000_000; 2]),
            ..S0
        });
        assert_eq!(act_at(&s, T0 + 10 * S, moved), Act::None);
        assert_eq!(s.since_last(&stood(moved, STEP)), Some(([0, 0], [0, 0])));
        assert_eq!((s.resting(), s.waiting()), (6, None));
    }

    #[test]
    fn the_resting_orders_are_bids_then_asks_nearest_first_with_what_each_has_left() {
        let mut s = resting_list_1();
        s.closed(&id("L1-2"), Answer::Filled);
        let left = |i: &ClientOrderId| if *i == id("L1-4") { 5 } else { 7 };
        let shown: Vec<_> = s
            .orders(left)
            .iter()
            .map(|r| (r.id.to_string(), r.side, r.price, r.left))
            .collect();
        let of = |n: usize, left: i64| {
            let q = quotes()[n - 1];
            (format!("L1-{n}"), q.side, q.price, left)
        };
        assert_eq!(shown, [of(1, 7), of(3, 7), of(4, 5), of(5, 7), of(6, 7)]);
    }

    #[test]
    fn a_dry_run_list_rests_at_once_and_a_mass_cancel_clears_it() {
        let mut s = ListState::default();
        s.assume_rested(T0, &quotes(), S0);
        assert_eq!(s.resting(), 6);
        assert_eq!(s.waiting(), None);
        assert_eq!(act_at(&s, T0 + 10 * S, C0), Act::None);
        assert!(s.uncovered());
        s.assume_canceled(T0 + 10 * S);
        assert_eq!(s.resting(), 0);
        assert!(!s.uncovered());
        assert_eq!(act_at(&s, T0 + 11 * S, C0), Act::None);
        assert_eq!(
            act_at(&s, T0 + 12 * S, C0),
            Act::Send(Trigger::NothingRests)
        );
    }
}
