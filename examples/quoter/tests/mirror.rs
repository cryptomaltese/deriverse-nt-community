//! The ladder mode has one rule for both sides. A market and the same market
//! upside down, every price reflected around one, its bids and asks swapped,
//! each side's numbers and limit given to the other: the quoter places, keeps,
//! takes off and waits for the reflected prices. A rule on one side alone fails
//! here. Sizes are left out: a bid's budget is in USDC, an ask's in SOL.

use std::collections::HashMap;

use deriverse_quoter::config::Numbers;
use deriverse_quoter::gate::Admit;
use deriverse_quoter::inventory::Band;
use deriverse_quoter::keep;
use deriverse_quoter::ladder::{Quote, Side, ASK, BID};
use deriverse_quoter::ladder_list::{Act, Answer, Hold, ListState, Sent, Trigger};
use deriverse_quoter::ladder_mode::{self, Drawing, Inputs};
use nautilus_model::identifiers::ClientOrderId;

/// 58 USDC: both markets lie between 50 and 66, on one price step and one
/// minimum order.
const AROUND: i64 = 58_000_000_000;
const STEP: i64 = 5_000_000;
const SOL: i64 = 1_000_000_000;

fn reflect(price: i64) -> i64 {
    2 * AROUND - price
}

/// A moment of a market: the fair price and the venue's touch.
#[derive(Clone, Copy, Debug)]
struct Moment {
    fair: i64,
    bid: i64,
    ask: i64,
}

impl Moment {
    fn reflected(self) -> Self {
        Self {
            fair: reflect(self.fair),
            bid: reflect(self.ask),
            ask: reflect(self.bid),
        }
    }
}

/// `side` with the budget that quotes about 0.5 SOL a level on `k`.
fn funded(side: Side, k: u8) -> Side {
    let budget = if k == BID { 120_000_000 } else { 2 * SOL };
    Side { budget, ..side }
}

fn reflected(n: Numbers) -> Numbers {
    Numbers {
        bid: funded(n.ask, BID),
        ask: funded(n.bid, ASK),
        limits: [n.limits[1].map(reflect), n.limits[0].map(reflect)],
    }
}

/// What a decision did, prices alone: the action, each side's prices placed
/// and taken off, held at its limit, waiting, and its steps moved.
#[derive(Debug, PartialEq, Eq)]
struct Did {
    act: Act,
    placed: [Vec<i64>; 2],
    off: [Vec<i64>; 2],
    kept: [usize; 2],
    held: [bool; 2],
    waiting: [bool; 2],
    moved: [i64; 2],
}

impl Did {
    fn reflected(self) -> Self {
        let prices = |[b, a]: [Vec<i64>; 2]| {
            let flip = |p: Vec<i64>| p.into_iter().map(reflect).collect::<Vec<i64>>();
            [flip(a), flip(b)]
        };
        Self {
            act: self.act,
            placed: prices(self.placed),
            off: prices(self.off),
            kept: [self.kept[1], self.kept[0]],
            held: [self.held[1], self.held[0]],
            waiting: [self.waiting[1], self.waiting[0]],
            moved: [-self.moved[1], -self.moved[0]],
        }
    }
}

/// A quoter's ladder on a market, every list and mass cancel answered whole
/// at once.
#[derive(Default)]
struct Quoter {
    list: ListState,
    left: HashMap<ClientOrderId, i64>,
    sent: usize,
}

impl Quoter {
    /// After a decision under no gap, a side with a quote to send has an order
    /// on the book.
    fn rests_what_it_may(&self, d: &Drawing) {
        let quoted = ladder_mode::quoted(d);
        for side in [BID, ASK] {
            let rests = self.list.rests_on(side);
            assert!(rests || !quoted[usize::from(side)], "{side} {d:?}");
        }
    }

    fn decide(&mut self, now: u64, m: Moment, n: &Numbers, steps: u32, version: u64) -> Did {
        let admit = Admit {
            bid: true,
            ask: true,
        };
        let d = ladder_mode::draw_ladder(&Inputs {
            centre: m.fair,
            venue_bid: m.bid,
            venue_ask: m.ask,
            venue_bid_size: SOL,
            venue_ask_size: SOL,
            own_bid: None,
            own_ask: None,
            inventory: 500 * SOL,
            band: Band {
                target: 500 * SOL,
                half_width: 400 * SOL,
            },
            balances: None,
            left: [None; 2],
            numbers: *n,
        });
        assert!(d.error.is_none() && d.dropped.is_empty(), "{d:?}");
        let out = ladder_mode::out_of_reach_whole(&d);
        let hold = Hold {
            over: false,
            price_ns: 0,
            other_ns: 0,
        };
        let act = self.list.act(now, &d, version, admit, steps, hold);
        let orders = self.list.orders(|id| self.left[id]);
        let mut did = Did {
            act,
            placed: Default::default(),
            off: Default::default(),
            kept: [0; 2],
            held: d.stands.map(|s| s.is_some_and(|s| s.at_limit)),
            waiting: [BID, ASK].map(|k| out[usize::from(k)] && !self.list.rests_on(k)),
            moved: self.list.since_last(&d.stands).map_or([0; 2], |(m, _)| m),
        };
        let mut off: Vec<ClientOrderId> = orders.iter().map(|r| r.id).collect();
        match act {
            Act::None => {
                self.rests_what_it_may(&d);
                return did;
            }
            Act::MassCancel => {
                self.list.mass_cancel_sent(now);
                for id in &off {
                    assert_eq!(self.list.closed(id, Answer::Canceled), None);
                }
            }
            Act::Send(_) => {
                let venue = ladder_mode::ladder_venue(d.centre);
                let partial = keep::partial(&d.quotes, &orders, &venue);
                let place: Vec<Quote> = match &partial {
                    Some(p) => {
                        off.clone_from(&p.take_off);
                        did.kept = p.counts.map(|c| c.stayed);
                        p.place.clone()
                    }
                    None => d.quotes.clone(),
                };
                let sent = Sent {
                    mark: Some(ladder_mode::marks(&d.quotes, 10_000)),
                    ..Sent::of(&d, version, admit)
                };
                let mut members = Vec::new();
                for q in &place {
                    self.sent += 1;
                    let id = ClientOrderId::from(format!("O-{}", self.sent).as_str());
                    self.left.insert(id, q.size);
                    members.push((id, *q));
                    did.placed[usize::from(q.side)].push(q.price);
                }
                if members.is_empty() {
                    self.list.stands(sent);
                } else {
                    let keeps = partial.is_some().then_some(off.as_slice());
                    self.list.sent(now, &members, sent, keeps);
                    for (id, _) in &members {
                        self.list.accepted(id, None);
                    }
                }
            }
        }
        for r in orders.iter().filter(|r| off.contains(&r.id)) {
            did.off[usize::from(r.side)].push(r.price);
        }
        self.rests_what_it_may(&d);
        did
    }
}

/// Whole numbers from 0 to under `n`, the same at every run.
struct Dice(u64);

impl Dice {
    fn under(&mut self, n: u64) -> i64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        ((self.0 >> 33) % n) as i64
    }

    fn side(&mut self, k: u8) -> Side {
        let near = 1 + self.under(3) as u32;
        let side = Side {
            near,
            far: near + self.under(5) as u32,
            tilt: 10_000,
            budget: 0,
            // One side in five quotes nothing.
            count: self.under(5) as u32,
        };
        funded(side, k)
    }
}

/// What the walks went through, so that none of the rules is left out.
#[derive(Debug, Default)]
struct Seen {
    centre: usize,
    touch: usize,
    reach: usize,
    cancels: usize,
    kept: usize,
    held: usize,
    waiting: usize,
}

impl Seen {
    fn count(&mut self, did: &Did) {
        self.centre += usize::from(did.act == Act::Send(Trigger::Centre));
        self.touch += usize::from(did.act == Act::Send(Trigger::Touch));
        self.reach += usize::from(did.act == Act::Send(Trigger::Reach));
        self.cancels += usize::from(did.act == Act::MassCancel);
        self.kept += usize::from(did.kept.iter().any(|n| *n > 0));
        self.held += usize::from(did.held.iter().any(|h| *h));
        self.waiting += usize::from(did.waiting.iter().any(|w| *w));
    }
}

/// `walks` of 300 decisions, the market of each from `market`, and its limits
/// from `limit` (the side, the dice): every one as its reflection's.
fn walks(
    seed: u64,
    market: impl Fn(&mut Dice, Moment) -> Moment,
    limit: impl Fn(&mut Dice, u8) -> Option<i64>,
) -> Seen {
    let mut dice = Dice(seed);
    let mut seen = Seen::default();
    for walk in 0..200 {
        let (mut a, mut b) = (Quoter::default(), Quoter::default());
        let mut m = Moment {
            fair: AROUND,
            bid: AROUND - STEP,
            ask: AROUND + STEP,
        };
        let mut n = Numbers {
            bid: dice.side(BID),
            ask: dice.side(ASK),
            limits: [BID, ASK].map(|k| limit(&mut dice, k)),
        };
        let steps = 1 + dice.under(3) as u32;
        let mut version = 0;
        for k in 0..300 {
            m = market(&mut dice, m);
            if dice.under(60) == 0 {
                n.limits = [BID, ASK].map(|k| limit(&mut dice, k));
                version += 1;
            }
            let did = a.decide(k, m, &n, steps, version);
            let other = b.decide(k, m.reflected(), &reflected(n), steps, version);
            seen.count(&did);
            assert_eq!(did, other.reflected(), "walk {walk}, {k}: {m:?} {n:?}");
        }
    }
    seen
}

/// The market walks a few steps at a time, on a step or between two, through
/// limits 20 steps around it.
#[test]
fn near_its_limits_a_ladder_is_the_reflection_of_its_reflection_s() {
    let market = |dice: &mut Dice, m: Moment| {
        let back = (AROUND - m.fair) / 16;
        let off = [0, 0, 1_250_000, 2_345_678][dice.under(4) as usize];
        let fair = (m.fair + back) / STEP * STEP + (dice.under(7) - 3) * STEP + off;
        // The touch, now and then through the ladder.
        let bid = fair / STEP * STEP + (dice.under(6) - 4) * STEP;
        Moment {
            fair,
            bid,
            ask: bid + (1 + dice.under(4)) * STEP,
        }
    };
    let limit = |dice: &mut Dice, _: u8| {
        let near = AROUND + (dice.under(41) - 20) * STEP + dice.under(2) * 1_234_567;
        (dice.under(4) > 0).then_some(near)
    };
    let seen = walks(7, market, limit);
    assert!(
        seen.centre > 1_000 && seen.touch > 100 && seen.kept > 1_000 && seen.held > 1_000,
        "{seen:?}"
    );
}

/// The market jumps between three prices 0.50 apart, the limits about 8% from
/// the middle one. 8% is of the market's own price, so the two markets' reach
/// differs by 0.08 away from the middle: no limit lies that close to an edge.
#[test]
fn about_the_reach_of_its_limits_a_ladder_is_the_reflection_of_its_reflection_s() {
    let market = |dice: &mut Dice, m: Moment| {
        if dice.under(5) > 0 {
            return m;
        }
        let mid = AROUND + (dice.under(3) - 1) * 500_000_000;
        Moment {
            fair: mid,
            bid: mid - STEP,
            ask: mid + STEP,
        }
    };
    // At the middle price the reach ends at 4.64: on both sides of it.
    let limit = |dice: &mut Dice, side: u8| {
        let away = 4_640_000_000 + (dice.under(7) - 3) * STEP;
        let limit = if side == BID {
            AROUND - away
        } else {
            AROUND + away
        };
        (dice.under(4) > 0).then_some(limit)
    };
    let seen = walks(11, market, limit);
    assert!(
        seen.reach > 100 && seen.cancels > 100 && seen.waiting > 1_000 && seen.kept > 100,
        "{seen:?}"
    );
}
