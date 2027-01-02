# deriverse-quoter

`drv-quoter`: a two-sided post-only market maker on `WSOL-USDC.DERIVERSE`, run
inside a NautilusTrader `LiveNode` on this repository's Deriverse adapter
(`deriverse-nt`, the workspace's root package; Nautilus crates `0.69.0`), around
a reference price from NautilusTrader's own Hyperliquid data client in the same
node. It logs the order events, fills and markouts of a run (Run directory),
for judging the adapter's execution afterwards. It is a starting point for a strategy on the
adapter and the harness of a soak test ([`tools/soak`](../../tools/soak/README.md)).
The sections Model to Scope are its spec; Build and the figures measured on
mainnet follow it.

## Model

Units: prices USD, raw prices USD × the adapter's `DF`; quantities SOL,
nano-SOL = SOL × 10⁹; time UNIX ns.

**Reference.** R = (bid + ask) / 2 of the latest sample of the run's
`Reference` (Seams, below); recv = the sample's receive time, ts = its
source's time of it. age(R) = now − min(recv, ts). R is fresh iff age(R) ≤
`ref_stale_s`. The default reference (Constants) takes as a sample each
`QuoteTick` of its instrument whose prices are finite and > 0 with bid ≤ ask,
and drops any other, keeping the sample it has: recv = the tick's `ts_init`
(the client's receive time), ts = its `ts_event` (Hyperliquid's time). Every
quote the strategy receives of another instrument than its own goes to the
reference and makes no decision.

**Venue.** The touch (b_v, a_v) of the last `QuoteTick` of the instrument, the
sizes (n_b, n_a) at it, and its age = now − its arrival at the strategy. m_v =
(b_v + a_v) / 2.

**Basis and fair value.**

- Observation x = m_v − R, taken at the decisions of warming and trading, iff
  R is fresh, age(venue) ≤ `venue_stale_s`, b_v < a_v, and no side of the
  touch is the strategy's alone. The bid side is when b_v is the price of the
  strategy's live bid and n_b ≤ that order's leaves quantity in the node's
  cache (any n_b when the cache does not hold the order); the ask side
  likewise with a_v, n_a and the live ask (live: pending, resting, modifying
  or cancelling).
- B: the first x sets B; each later x at Δt after the previous one:
  B ← B + (1 − 2^(−Δt / `basis_half_life_s`)) · (x − B).
- Warm: B set and now − (time of its first x) ≥ `warmup_s`.
- F = R + B, defined iff R is fresh and B is set.

**Inventory.** I = I₀ + Σ σ·q over the strategy's fills (σ = +1 buy, −1 sell),
I₀ = the base currency's total balance of account `DERIVERSE-001` when the
basis warms. In `dry-run`, I₀ = T and nothing fills: I = T.

**Band.** T = `target_sol`, W = `band_sol`; upper edge T + W, lower edge T − W.

**Skew.** s = k · clamp((I − T) / W, −1, 1), k = `skew_bps`.

**Desired prices.** h = `half_spread_bps`; step(p) = the adapter's
`spot_price_step_raw(p)`, the venue's price step at p.

- x_b = F · (1 − (h + s)/10⁴) and x_a = F · (1 + (h − s)/10⁴), each rounded
  to the nearest raw unit; bid₀ = ⌊x_b⌋ on step(x_b), ask₀ = ⌈x_a⌉ on
  step(x_a).
- The touch: b = max(b_v, own live bid price), a = min(a_v, own live ask
  price).
- bid = bid₀ if bid₀ < a, else the highest step price < a; ask = ask₀ if
  ask₀ > b, else the lowest step price > b.
- No quotes when b ≥ a, bid ≤ 0 or bid ≥ ask.

**Sizes.** Q = `quantity_sol`, m(p) = the venue minimum order at price p
(Constants), inc = the instrument's size increment. bid size = ⌊min(Q, T + W −
I) / inc⌋ · inc, ask size = ⌊min(Q, I − (T − W)) / inc⌋ · inc; a side whose
size is < m(p) at its own price p has no order. A side with a price and a
size > 0 under m(p) is under the minimum; an `under_minimum` event (`bid`,
`ask`: each side under it or not) is written when that changes, from neither
side under it at the start.

**Gate.** At each decision that prices quotes, the run's `QuoteGate` (Seams)
sees the proposal: now, F, R, the venue's touch, I, and each side's desired
price and size, or none. It admits each side or withholds it; a withheld side
has no desired order at that decision. A `gate` event is written at its
first answer and when its answer changes. The default admits both sides.

**Orders.** Without a `[ladder]` table, every order of `run` is LIMIT, GTC,
post-only, of its side's size at its side's desired price, one order per side
at a time; with one, Ladder mode (below).

**Side state.** none → pending (submitted) → resting (accepted; price updated
by `OrderUpdated`) → cancelling (cancel sent) → none; resting → modifying
(modify sent; its live price the resting one) → resting, at the
`OrderUpdated`'s price, or at its price before the modify (the node's price
when it has one) on `OrderModifyDenied` or on `OrderModifyRejected` with any
reason but `INFLIGHT_TIMEOUT`, with last = that answer's arrival.
`OrderModifyRejected` with reason `INFLIGHT_TIMEOUT` (the root README,
"Replacing quotes") is no refusal: it leaves the side modifying, its wait
counted from the modify. A
mass cancel takes a resting or modifying side to cancelling, with last = the
mass cancel; a cancelling side's modify answer leaves it cancelling (an
`OrderUpdated` moves its live price). `OrderRejected`, `OrderDenied`,
`OrderCanceled`, `OrderExpired` and a fill that closes the order → none (from
modifying too; a fill that does not close it leaves the state). A refused
cancel (`OrderCancelRejected`, `OrderCancelDenied`) → resting when the node's
order is open, else none; `OrderCancelRejected` with reason
`INFLIGHT_TIMEOUT` is no refusal: it leaves the side cancelling, its wait
counted from the cancel. One whose reason says that its transaction is
identical to one already signed was not sent: the side rests again, and it
does not count in c; the same goes for a refused modify, whose gap runs from
the refusal. c = the larger of the side's refused cancels in a
row while the node held its order open (a submit and the side's none reset it)
and its refused modifies in a row (a submit, an `OrderAccepted`, an
`OrderUpdated` and the side's none reset it).

**Requote mode** `requote_by`: `replace` (default) or `cancel`.

**Action per side**, at each decision, gap = `min_action_gap_ms`, last = the
latest of the side's submit, cancel and modify, the mass cancel that took it
and the arrival of a modify's refusal (Side state):

| State | Desired | Action |
|---|---|---|
| none, its last order cancelled for a requote, with a price desired at every decision that priced quotes since its `OrderCanceled` and no mass cancel since | price p | submit at p |
| none, otherwise | price p | submit at p when now − last ≥ gap (or never acted) |
| resting at p₀ | none | cancel when now − last ≥ gap |
| resting at p₀ | price p, size q | when \|p₀ − p\| ≥ `requote_steps` · step(p) and now − last ≥ gap: by `cancel`, cancel for a requote; by `replace`, modify to price p and quantity f + q, f = the node's filled quantity of the order when the modify is sent (Invariant 3) |
| pending, cancelling, modifying | any | hold |

The modifies of one decision go out as one call: `modify_order` for one side,
`modify_orders` for both.

While paused or stale, the desired price of each side is none.

**Pause.** Each decision that finds a fresh R with a new receive time adds a
sample (time = the earlier of its ts and its receive time), drops the
oldest-arrived samples while their time is more than `pause_window_s` before
the new one's, and evaluates the breach there over the samples kept: (max − min)/min · 10⁴ > `pause_move_bps`. A breach while not paused starts a pause: one mass cancel.
The pause ends when now − the last breaching sample's time ≥ `pause_calm_s`.
While paused: no submit.

**Fair-value gap.** g = |F − m_v| / m_v · 10⁴, at each decision while trading
with F defined and age(venue) ≤ `venue_stale_s`. g > `max_fair_gap_bps` while
no gap pause holds starts one: one mass cancel. It ends at the first decision
that finds no such g and now − the last such g ≥ `pause_calm_s`. While it
holds: no submit.

**Stale.** R not fresh, or age(venue) > `venue_stale_s` (or no venue quote):
one mass cancel when it becomes so; while it stays so, no submit; quoting
resumes when both are fresh. It is followed from the first decision of
trading: a run that enters trading stale starts a stale suspension there.

**Suspension starts.** A pause, a fair-value gap pause and a stale
suspension each log and count their start on the decision where it occurs (a
pause also while warming); the starts of one decision send one mass cancel
between them (none while warming).

**Profit and loss.** At fair value F (the last defined F):
pnl = cash + (I − I₀) · F − n · L · 10⁻⁹ · F, L = the base fee (Constants) +
⌈`compute_unit_limit` · `priority_fee_microlamports` / 10⁶⌉ lamports, cash = Σ (−σ·p·q) − Σ
commission (a rebate is a negative commission; a commission in the base
currency × F, × the fill's price while no F is defined), n = transactions the
strategy caused (each submit, cancel and modify call, each mass cancel while an
order is open, less each `OrderDenied` and `OrderCancelDenied`, and one per
modify call when `OrderModifyDenied` answers its last order out; an order is
out from the call until its `OrderUpdated`, its refusal other than
`INFLIGHT_TIMEOUT`, or its close), counted from the start of trading: the
clearing mass cancels of `--cancel-resting` before it are in `mass_cancels`,
not in `transactions` or the network fee. Split: pnl = spread +
markout − commission − network, spread = Σ σ·q·(F_fill − p), markout =
Σ σ·q·(F − F_fill), F_fill = F at the fill's arrival.

**Stops**, checked in this order at each decision while trading, each ending
the run with its reason: Ctrl-C or SIGTERM (`interrupted`, also in every other
phase before a stop; a run that has stopped keeps its reason); pnl < −`loss_total_usd` (`loss_total`); pnl − pnl(now − 1 h) <
−`loss_hour_usd`, pnl(t) the sample at or just before t, pnl being sampled
at the decisions of trading, at most once a second, and 0 at its start
(`loss_hour`); more than `max_rejects_in_row` `OrderRejected` + `OrderDenied`
with no `OrderAccepted` between (`rejects`); c of either side >
`max_cancel_refused_in_row` (`cancel_refused`); a side pending for more than
`answer_wait_s` since its submit, cancelling for more than `answer_wait_s`
since its cancel or the mass cancel that took it, or modifying for more than
`answer_wait_s` since its modify (`no_answer`, the detail naming the side and
its order); now − start ≥ `duration_s` (`duration`, also while warming).
Also `open_orders_at_start`, `not_ready`, `bad_reference` (the start check),
`node_stopped`, `panic`, `error` (a strategy callback's panic or error; what
that callback had not yet recorded, a fill included, is in none of the run's
figures).

**Start check.** Within `start_wait_s` of the start: the instrument in the
node's cache, the account's base and quote balances (`run`), a venue quote of
age ≤ `venue_stale_s`, and R fresh; past it with any missing → `not_ready`,
naming each. Then, in `run`, the open-orders check (`open_orders_at_start`,
`--cancel-resting`); then warm-up. When B warms: |B| / R · 10⁴ >
`max_basis_bps` → `bad_reference`; in `run`, no base balance → `not_ready`. The start
check passes when the run enters trading. Before it passes, a stop, a signal
included, sends nothing (no mass cancel, from the strategy or from
`on_stop`); in `run`, a stop with no detail of its own takes one that says
what the run sent: nothing, or the clearing mass cancel (and how many
times).

**Exit** (`run`): one `cancel_all_orders` of the instrument with no side (the
adapter's `SpotMassCancel`), then at each decision, before its markouts and
equity line: nothing outstanding → end; `exit_wait_s` after the stop → end,
with what is outstanding left; an order open that the last mass cancel did
not cover, or any order open the resend wait (Constants) after that mass
cancel → another mass cancel. Outstanding: every order of the strategy on the
instrument that the node's cache does not hold as closed (`INITIALIZED` and
`SUBMITTED` included), and every order open or in flight on the instrument. The
node then stops. A stop whose exit returns an error or panics → phase
`exit_failed` (`done` before the start check passes), and the node stops.
`on_stop`, once the start check has passed and in every phase but `done`, sends
one mass cancel; the node's post-stop delay (10 s) bounds its answer. When that
mass cancel cannot be sent (an error or a panic), the stop's detail says no
mass cancel could be sent and the run ends as any other.

**End.** The end of a run hands the process its reason, detail, pnl and
fills, then writes the missing markouts, the equity line and the summary; a
panic in one of those three is logged and the others are still written.

**Markouts.** For each fill at price p, quantity q, side σ, at each markout
horizon H (Constants) after the fill (its `ts_event` when ≤ now and ≥ now −
600 s, else its arrival): F and m_v at the first decision at or after the
horizon; markout = σ·(v − p)/p · 10⁴ bps and σ·(v − p)·q USD for v ∈ {F, m_v}.
An F undefined at that decision gives no F markout for the horizon. A
horizon not reached at the end is missing.

**Decisions** run on every `QuoteTick` of the instrument and on a one-shot
timer re-armed every `tick_ms`. Phases: starting → (clearing) → warming →
trading → exiting (or exit_failed) → done.

**Ladder** (`ladder::draw`, printed by `draw`). Integer arithmetic in raw
units: prices × `DF` (10⁹), sizes in the asset's raw unit, a bid side's
budget in the quote currency's raw unit and an ask side's in the asset's.
Inputs: a centre c; per side `near` and `far` (levels), a tilt t, a budget
B and a count; the price step s the levels are counted on, the size step
z, the minimum size z_min, and the decimals d_a of the asset and d_c of the
quote currency (`Venue`); the venue's price step at a price p, σ(p), and its
minimum size at p, m(p). F = `TILT_FLAT` (Constants).

- Level k ≥ 1: its price p, a bid's (⌈c/s⌉ − k)·s, an ask's (⌊c/s⌋ + k)·s.
  Level 1 is the nearest step price strictly beyond c.
- Its grid price g: a bid's ⌊p/σ(p)⌋·σ(p), an ask's ⌈p/σ(p)⌉·σ(p) (the
  adapter's `bid_on_step` and `ask_on_step`, with σ for the venue's
  step). A level with g ≠ p is moved: (side, p, g).
- A side's levels: none at count 0; `near` at count 1; else near +
  ⌊(far − near)·j/(count − 1)⌋ for j = 0 … count − 1, equal neighbours
  merged; nearest first. n = the levels kept.
- Shares, i = 0 … n − 1 nearest first: B at n = 1; else
  ⌊B·(t·(n − 1) + (2F − 2t)·i) / (F·n·(n − 1))⌋, the flat share B/n × t/F
  at the nearest level and × (2 − t/F) at the farthest, linear between. For
  B ≥ 0 each share is ≥ 0, Σ ≤ B and B − Σ < n.
- The levels of a side with one grid price g are one quote at g; its share
  is the sum of theirs; the quotes keep the order of their first levels.
- Size: an ask's is its share; a bid's is ⌊share·10^d_a·`DF` /
  (g·10^d_c)⌋, at most `i64::MAX`. A size ≤ 0 is no quote; any other is
  floored to a multiple of z, and is no quote when that leaves 0.
- A size under max(z_min, m(g)) at its grid price g is dropped; every other
  quote keeps its size.
- Output: the quotes, the dropped quotes and the moved levels (`moved`),
  each bids then asks, nearest first. Every bid is below c and every ask
  above it. With σ the venue's step, every price is a multiple of σ at it.
- Refused, in this order: the two counts' sum > `MAX_QUOTES`; per side, the
  bid's before the ask's, t > 2F, then count ≥ 1 with near = 0 or far <
  near; s ≤ 0 or z ≤ 0; then per level, bids then asks, nearest first: p
  outside 1 … `i64::MAX`, σ(p) ≤ 0, g outside 1 … `i64::MAX`.

### Ladder mode

A config with a `[ladder]` table quotes a ladder: the rules below replace
Desired prices, Sizes, Gate, Orders, Side state, Requote mode and Action per
side; every other rule above holds, as amended here.

**Numbers.** Per side `near`, `far`, `tilt`, `count` and `budget` (Ladder's
inputs), the bid's budget in USDC and the ask's in SOL, each made raw at its
currency's decimals (6, 9) to the nearest unit. Refused: a budget not finite
or < 0, a bid's above 10⁹ USDC, an ask's above 10⁹ SOL; then Ladder's
refusals that precede its levels (the counts' sum, a tilt, a side's levels),
as `ladder::check_numbers` gives them. A count of 0: no quote on that side.

**Limit.** Optionally per side, `limit`: the nearest price at which it quotes, in
USD, made raw to the nearest unit (absent: none). Refused: not finite, ≤ 0
once raw, or, on a side of a count > 0, a price at which the side held there has
no grid price in 1..2⁶³ − 2 at its level `far`. Farther is lower for a bid and higher for an ask; the rule is one for
both sides. At a fair price c with σ = step(c), a side of a count > 0 stands at a
centre c_k on a step σ_k:

- without a limit, or when the grid price of its level `near` around c on σ is
  the limit or farther: c_k = c, σ_k = σ;
- else it is held at its limit: p = the limit moved farther onto the venue's
  step (Constants), σ_k = step(p), c_k = p + `near` · σ_k for a bid and p −
  `near` · σ_k for an ask, so that its level `near` is p.

A side moves from one stand to another, σ_k the first's, by the change of
⌈c_k / σ_k⌉ for a bid and of ⌊c_k / σ_k⌋ for an ask when it is held at neither;
else by the change of its level `near`'s grid price over σ_k, toward 0. The two limits are independent; a bid's above an ask's is no refusal.

**Numbers in force.** The steer file's version in force once it has one, else
the table's (version 0). The steer file (`steer_file`), a JSON document of
`seq` (u64), `bid` and `ask`, each of the fields above, and optionally
`requote_steps`, `min_action_gap_ms`, `requote_taken`, `range` and `stop_after`
(Interfaces), is read by a thread of the quoter at the strategy's start and every
`steer_poll_ms`. Per read, in this order: equal to the previous read, or no file → nothing; a read that
fails, more than the steer file's most bytes (Constants), a document not of
that shape, numbers refused, `requote_steps` or `min_action_gap_ms` outside
the config's bounds for its key, or a `requote_taken`, a range or an amount
refused → one refusal; the version in force's seq, numbers and optional fields → nothing; else the next version (1, 2, …) is in force. A
document that is not JSON of that shape is refused by its position and
serde's category, never its text; a budget or an optional field refused names
its key, never its value. The strategy reads the version in force under a
lock. At each decision, in every phase, the thread's notes since the previous
one are events: `steer` per version, `steer_refused` per refusal.

**Settings in force.** In Ladder mode `requote_steps` and `min_action_gap_ms`
are, each, the version in force's when it has the field, else the config's.
The `min_action_gap_ms` in force holds only a list that redraws a resting
ladder of the same version, the gate taking no side out of it and letting none
back (Decision, step 5), no side of which rests
more than it may (Total amounts) or, filled whole, would take I outside
[T − W, T + W], and, when that ladder's list has a mark, only by `centre`,
`touch` or `reach`; every other action of a decision takes the lesser of it and the
config's.

**Mark.** The version in force's `requote_taken`, a number of orders
(absent: none; the table has none), taken to the nearest 1/10 000 and at most
32. Refused: not finite, < 0. A list decided under one has a mark per side:
what rests at that many of the side's prices once the list has landed, nearest
first, the last one in part, rounded down to the nano-SOL; all of it when it
has no more. What is taken from a side of a list: the quantity of the fills
booked since its send of its orders, those that stay under it included, partial
or whole. The side has reached its mark when something was taken from
it, and that is the mark or more or none of its orders rests.

**Price range.** The version in force's `range`: `min` and `max` in USD, each
optional (absent: no limit; the table has none), made raw to the nearest unit.
Refused: a price not finite or ≤ 0, min ≥ max. It moves no quote and takes
none out: it holds a suspension, `range`. At each decision while trading with F
defined, c = F raw and σ = step(c): r = min(c − min, max − c), a limit
absent left out; near = the least `near` and far = the greatest `far` of the
sides with a count > 0; resume = far, or near + `requote_steps` when far =
near. It holds when r < near · σ; when near · σ ≤ r < resume · σ, if it held at
the last such decision and that one read the same version; else, and with no
limit or no side with a count > 0, it does not. So a range under 2 · resume · σ
wide, once it holds, holds until the next version.

**Total amounts.** The version in force's `stop_after`: `id` (u64), `usdc`,
the most the bids spend in all, and `sol`, the most the asks sell in all, each
amount optional (absent, or no `stop_after`: no limit; the table has none) and
made raw as a budget is. Refused: an amount not finite, ≤ 0 (once raw too), or
above its side's most budget. The count: an id and four sums over the fills
booked (Inventory) since it began, paid and got (price · quantity of the buys
and of the sells, each fill's to the nearest raw USDC), bought and sold
(quantity, SOL).

- At each decision while trading, before the suspensions are read: a
  `stop_after` whose id is not the count's begins a count of that id, its
  sums 0. Any other version leaves the sums as they are. No fill is counted
  before a first count.
- Left: max(0, `usdc` − max(0, paid − got)) for the bids, max(0, `sol` −
  max(0, sold − bought)) for the asks; no limit without the amount. So what
  comes back is left again, and never more than the amount.
- At A decision's step 1, a side with a count > 0 and an amount is used up
  when what is left funds none of its quotes: Ladder of that side alone where
  it stands (Limit), its count 1 and its budget what is left, gives no quote and
  is not refused. While it has both and the run goes on, it stays used up until more is left than when it was
  found so. A side used up may rest 0, any other what is left. A side rests
  what its resting orders trade when filled whole: the bids' Σ price ·
  quantity left, rounded down to the raw USDC, the asks' Σ quantity left; in
  `dry-run`, 0.
- Done: a side has a count > 0, and each that has is used up. Nothing rests
  then, and the run goes on: a version with more left or another id quotes
  again.
- The count's file, `<steer_file>.spent`, holds the last `stop_after` event
  (Interfaces) of `run`, written at each change of the count, its amounts,
  its sides used up or done, to `<steer_file>.spent.tmp`, renamed onto it.
  `dry-run` and `run` read it before the node is built and go on from its id
  and sums; without the file there is no count yet; a file that cannot be read
  or is no count refuses the command (exit 2). `dry-run` does not write it.
  A write of it lost (its queue full, or the write failed: Interfaces) with
  no later one written stops the run (`count_unsaved`), which writes the event
  and the file once more at its end. A run that dies, or whose last write is
  lost, leaves out of the file's count the fills since the last one written,
  and a run that dies those of the orders it left resting.

**A decision**, while trading with no suspension, its numbers and settings
those in force, of one version, which is the one Price range read:

1. Caps. c = F raw, to the nearest unit; each side stands as Limit says; g_far
   = the grid price of the bid level `far` where the bids stand (Ladder). The
   ask's budget is at most max(0, I − (T − W)); the bid's at most ⌊max(0, T + W − I) · g_far / 10¹²⌋ in raw
   USDC (0 when the bid's count is 0 or g_far ≤ 0). In `run`, each is at most
   ⌊B / 2⌋, B the account's total balance of its currency (free plus
   locked), raw; 0 when the node holds no such balance. Each is at most what
   its side may rest (Total amounts). The balances are behind a fill from its
   booking to the next account state the node receives.
2. The ladder: Ladder of each side of the capped numbers at its c_k, with s =
   σ_k, z = 0.000001 SOL, z_min = 0.02 SOL, d_a = 9, d_c = 6, σ the venue's step
   and m its minimum order (Constants), as `draw` draws it; a side whose capped budget
   is under its budget in force and of which a quote is dropped is drawn at
   the largest count below its own at which Ladder of that side alone drops
   none of its quotes, else at count 1, where its one quote is dropped. A
   refusal is no quote; a
   `no_ladder` event (`reason`: the refusal, or null when it clears) is
   written when the refusal changes, from none at the start.
3. Crossing: each bid ≥ a_v and each ask ≤ b_v (the touch as last seen) is
   taken out; at a side of the touch that is the strategy's alone (as Basis
   and fair value says, its live order as Basis observation below says),
   which the list takes off first, only a bid > a_v, or an ask < b_v. Reach: of
   a side with a limit, each quote left that is farther than m_v by more than 8%
   of m_v (`REACH_BPS`) is taken out, too far.
4. The gate sees the proposal of Gate with each side's nearest quote (its
   highest bid, its lowest ask); each quote of a side it withholds, those too far
   included, is taken out. A `gate` event as in Gate. A side waits when it then
   has a quote too far, none left and no order of the resting ladder; a `waiting`
   event is written when that changes for a side, from neither at the start.
5. Action. L = the list the resting ladder came from; gap, from the last list
   or mass cancel sent = the `min_action_gap_ms` in force when a quote is
   left, an order of the resting ladder rests, no side rests more than it may
   (Total amounts) or, filled whole, would take I outside [T − W, T + W], and
   the version in force is L's and `gate` below does not hold; else the lesser of it
   and the config's. When L has a mark, that gap holds `centre`, `touch`
   and `reach` alone, and the lesser of it and the config's every other action.
   - A list in flight, or within the gap: none.
   - No quote left: one mass cancel when an order of the resting ladder is
     uncovered, else none. None either when what rests only waits: the version in
     force is L's, no side rests more than it may or, filled whole, would take I
     outside [T − W, T + W], and each side an order rests on has a quote too far.
   - Else a list, by the first of these triggers that holds, else none:
     nothing rests or there is no L (`nothing_rests`); the version in force is
     not L's (`numbers`); a side that had a quote in L or has one left has moved
     `requote_steps` or more, up or down, from where it stood at L (Limit;
     `centre`); on a side, the gate's answer is
     not L's, and a quote is left where L had none or none where L had one
     (`gate`); an order of the resting ladder closed, or a fill was booked,
     since L was sent, as List state counts the closes (`closed`); on a side
     with a quote left, fewer taken out as crossing than at L's decision
     (`touch`), or as too far (`reach`); the balances were behind a fill at L's
     decision and are not now, and a side held at its limit has another capped
     budget than at L's (`balance`). When L has a
     mark, three stand in the place of `closed`: a side rests more than it may
     or, filled whole, would take I outside [T − W, T + W] (`over`); an order
     of the resting ladder closed by no fill since L was sent (`closed`); a
     side of L has reached its mark (`taken`).

**Orders that stay.** In `run`, a list decided under a `requote_taken` in
force leaves on the book what is already right. By side, at the price of each
quote left, q its size and r what the resting ladder's orders at that price
have left, together:

- no order there, or r > q: the quote is placed, and those orders come off;
- else those orders stay, and q − r floored to a multiple of z is placed
  behind them when it is at least max(z_min, m) at that price, else nothing.

An order of the resting ladder at no quote's price comes off. The list places
the first and names the orders that come off. It keeps no order (the resting
ladder comes off whole and every quote is placed) without a `requote_taken` in
force, and when: no order would stay; a side would take off more orders than
it places; more than 32 orders would rest; the last list resolved with no
order landed; a mass cancel covers an order of the resting ladder, or the last
one was not sent; the orders the node holds open on the instrument, whoever
placed them, are not the resting ladder's. A list that would place nothing is
not sent: L is that list from its decision on, with nothing closed or taken
since, and the gap still runs from the last one sent.

**A list**: the quotes it places, bids then asks, nearest first, each a LIMIT
GTC post-only order of its size at its price, in one `submit_order_list` with
`params = {"deriverse_mass_replace": true}`, and, when it keeps an order,
`"deriverse_take_off"`: the client order ids of the orders that come off (the
root README, "Replacing a ladder"). A `ladder` event is written per list
decided, before its send.

**List state.** A list is in flight from its send until each of its orders
has an answer: `OrderAccepted`, `OrderRejected`, `OrderDenied`,
`OrderCanceled`, `OrderExpired`, or a fill that closes it. An order of the
list in flight that is accepted, or filled whole, lands; at the list's first
landing, the orders it takes off leave the resting ladder, and those that stay
are its orders too. The
resting ladder: the orders landed and not closed (filled whole, canceled,
rejected, expired), each at its accepted price, moved by `OrderUpdated`.
Every fill booked (Inventory), partial or whole, of any order, counts as a
close: toward the list in flight when there is one, else at once. What is
taken from an order that stays under the list in flight counts for that list
once it lands, else for L. A list
resolved with an order landed is the one the resting ladder comes from, and
the closes counted are its own orders' and the fills booked since its send;
a list resolved with none leaves the resting ladder and L as they were and
adds the fills booked since its send to the closes counted. A fill of an order
that is neither the list in flight's nor the resting ladder's is taken from no
list (Mark). An order is
uncovered when no mass cancel since its acceptance covers it, or when the
last mass cancel was not sent (Stops); a mass
cancel covers every order resting when it is sent, until it is refused
(Stops). A partial fill closes no order.

**Counters.** A list refused whole (each order rejected or denied) is one
refusal in `rejects_in_row`; a list with an order landed resets it, as
`OrderAccepted` does. A list sent is one transaction (n, Profit and loss); a
list denied whole gives it back. `rejected` and `denied` count orders.

**Stops.** `rejects` counts as Counters says; `no_answer`: a list in flight
for more than `answer_wait_s` since its send, or, read before every other
stop, a list in flight that has had an order landed and an order
unanswered at each decision for the part-landed wait (Constants) or
longer, counted from the first decision that found it so (a list that
landed with logs the client could not read whole; the root README,
"Known limits"), each detail naming its orders and how many are
unanswered; `cancel_refused`: c
is the larger of either side's and the mass cancels refused in a row. A
mass cancel is refused at the first `OrderCancelRejected` or
`OrderCancelDenied` (`INFLIGHT_TIMEOUT` aside) of an order of the resting
ladder it covers, and then covers no order. One whose reason says that its
transaction is identical to one already signed was not sent: it is no
refusal, and its orders stay covered. An `OrderCanceled` of a covered order,
and a list resolved with an order landed, end the row. `count_unsaved`, read
after every other stop: a write of the count's file is lost (Total amounts).

**Suspensions and exit.** The `range` suspension is one of Suspension starts,
logged and counted as the others. A suspension's start sends its one mass cancel
(Suspension starts); while a suspension holds, no list is sent and, once no
list is in flight, an uncovered order of the resting ladder gets one mass
cancel: under no gap when a list landed since the last one, or when that one
was sent and none is refused in a row; else no sooner than the config's
`min_action_gap_ms` after the last list or mass cancel. The exit is Exit's: an
order of a list that lands after the stop's mass cancel is open and uncovered,
and the exit sends another.

**Basis observation.** In `run`, the strategy's live order of a side (Basis
and fair value) is every order of the resting ladder at the side's nearest
price, taken as one: its leaves quantity is their sum.

**Dry-run.** I = T and no balance cap; each list is taken as resting whole at
once and each mass cancel as answered at once; nothing is sent; a `ladder`
event per list.

## Interfaces

```
drv-quoter dry-run --config <toml>
drv-quoter run --config <toml> --keypair <path> [--cancel-resting]
drv-quoter rebalance --config <toml> --keypair <path>
drv-quoter cancel-all --keypair <path>
drv-quoter draw --centre <price> --bid <near>,<far>,<tilt>,<budget>,<count>
    --ask <near>,<far>,<tilt>,<budget>,<count>
    [--price-step <price>] [--min-size <qty>] [--size-step <qty>]
```

Every command but `draw` also takes `--rpc-url <url>`, `--ws-url <url>`,
`--api-key-file <path>` (the Deriverse endpoints; the Hyperliquid client runs at
its mainnet defaults). Every command is parsed by the adapter's `CliArgs` (the root
README, "Operator tools"); a line it refuses exits 2. `run`, `rebalance` and
`cancel-all` also take `--send-rpc-url <url>` and `--send-api-key-file
<path>`: the execution client's `send_rpc_url` and `send_api_key_path` (the
root README owns what they do), its sends' endpoint and that endpoint's key
file; and `--fallback-rpc-url <url>|none`, `--fallback-api-key-file <path>` and
`--fallback-after-ms <ms>`: its `fallback_rpc_url` (`none`: no fallback
endpoint), `fallback_api_key_path` and `fallback_after_ms`. A flag not given
leaves the adapter's default; `dry-run` refuses all five. The node's start-up
lines name each endpoint's host and whether a key goes to it, never the key:
`data rpc …, ws …` and `exec rpc …, ws …`, followed by `, send <host> (api key)`
or `(no api key)` when `--send-rpc-url` is given, and by `, fallback <host> …`
in the same form with a fallback endpoint in force.

| Command | Node | Does |
|---|---|---|
| `dry-run` | the Deriverse data client and the reference's clients | the model in full; each decision that prices quotes writes a `quote` line (F, R, B, s, desired prices and sizes, venue touch), in Ladder mode a `ladder` line per list instead; sends nothing; ends with the tuning summary |
| `run` | the same and the Deriverse execution client | refuses to start (`open_orders_at_start`, nothing sent) when the node's cache holds an open or in-flight order on the instrument; with `--cancel-resting`, mass cancels first, sent as the Exit sends them, and waited for `exit_wait_s` (an order still open then: `open_orders_at_start`) |
| `rebalance` | the Deriverse data and execution clients | one MARKET IOC order of ⌊\|T − balance\| / inc⌋ · inc toward T (balance = the base currency's total); nothing under the venue minimum order (Constants) at the MARKET order's bound over the node's last quote, computed as the adapter computes it (`execution::market_price_raw`, at the adapter's default `market_slippage_bps`, in the root README); the execution client computes the bound again over a fresh read of the book when it sends, and an order under the minimum at that bound (its bound fell to 50 USDC or less between the two reads) is refused by the venue (error 130), nothing filled; refused above `rebalance_max_sol`, or when the node holds an order on the instrument; prints each fill and the order's end |
| `cancel-all` | the Deriverse data and execution clients | one mass cancel of the instrument, waited for the `cancel-all` wait (others as the Exit sends them) |
| `draw` | none | the Ladder of `--centre` and the two sides, each `<near>,<far>,<tilt>,<budget>,<count>` (four whole numbers and a budget ≥ 0: the bid's in USDC, the ask's in SOL), at WSOL's and USDC's decimals (9, 6), its levels counted on the price step `--price-step` (default step(centre)), with σ = step, m = the venue minimum order at a price (Constants), the minimum size `--min-size` (default 0.02, the venue's least minimum order, Constants) and the size step `--size-step` (default `draw`'s size step, Constants); prints one `bid\|ask <price> <qty>` line per quote, then one `# dropped bid\|ask <price> <qty>` line per dropped quote, then one `# moved bid\|ask <from> -> <to>` line per moved level, at nine decimals, exit 0; a ladder refused: `no ladder: <reason>` on stderr, exit 2, nothing on stdout; a centre ≤ 0 refuses the line; reads and sends nothing |

`run`, `rebalance` and `cancel-all` end by printing each order outstanding on
the instrument (as in the exit, for the command's strategy) with its status and
`drv-spot-order cancel --keypair <k> --instr <i> --side bid|ask --order-id <n>`
(from its venue order id `<i>-<n>`; the adapter's tool; `<k>` is quoted for
a shell when it holds a character one would read), or, for an order
with no venue order id yet, with its status and `drv-exec-live gate0`, which
reads what the wallet has resting; `run` prints them before the run log's
writer is closed. A list that is not empty makes the exit
code non-zero. A first SIGINT/SIGTERM sets the strategy's interrupt, before
anything is written of it; a second one, or `exit_wait_s` + 30 s after the
first (30 s for `rebalance` and `cancel-all`), stops the node at once. From the
signal to the process's exit, a write to stdout or stderr that fails (a closed
pipe) is ignored: the stop, the summary and the exit code still come.

**Run directory** (`dry-run`, `run`): `runs/<YYYYMMDDTHHMMSSZ>/` under the
working directory, holding:

- `events.jsonl`: one line per order event the strategy receives,
  `OrderInitialized`, `OrderPendingUpdate` and `OrderPendingCancel` aside (kind, client
  and venue order id, side, price, quantity, status, `ts_event`; for a fill
  also trade id, liquidity side, commission and `reconciliation`; for
  `updated` the event's venue order id, `new_price` and `new_quantity`; for
  `modify_rejected`, `modify_denied` and `modify_timeout` (an
  `OrderModifyRejected` with reason `INFLIGHT_TIMEOUT`), and for
  `cancel_rejected`, `cancel_denied` and `cancel_timeout` (an
  `OrderCancelRejected` with reason `INFLIGHT_TIMEOUT`), the reason), per
  submit, cancel and mass cancel (with its reason), per modify (one line per
  order: client order id, side, `price` before, `desired`, `quantity` = the
  whole quantity asked, `filled`, `together` = sent with the other side), per
  gate answer that changed (`bid`, `ask`), per change of the sides under the
  minimum (`under_minimum`: `bid`, `ask`), and per start (with `reference` and
  `requote_by`; in Ladder mode `requote_by` null and `ladder` true), trading,
  pause, resume, fair-value gap pause and resume, stale, fresh, stop and exit;
  in Ladder mode also per list decided (`ladder`: `trigger`, `seq` (null for the
  table's numbers), `centre` and `step` (c and σ, USD), `at_limit` (whether its
  limit holds each side, `bid` and `ask`), `moved` (the steps each side moved from
  L, `bid` and `ask`, up > 0; Limit) and `taken` (from each side of L, `bid` and `ask`,
  SOL), both null without an L, `mark` (this list's, `bid` and `ask`, SOL, null
  for none), `budget` (`bid` in USDC and
  `ask` in SOL, capped), and `quotes`, `dropped`, `crossing`, `too_far` and
  `withheld`, each a list of `{side, level, price, size}`, `level` the first level of its
  side at the count drawn (Ladder mode, a decision, step 2) whose grid price
  is the quote's; `orders`: `bid` and `ask`, each the orders that `stayed`, the
  quotes `filled_up` (placed behind one that stays) and `new` (placed where none
  stays), and the orders `canceled`), per fill booked of an order of a list with a mark (`taken`:
  `side`, `taken` from it so far and its `mark`, SOL), per change of the ladder's refusal
  (`no_ladder`: `reason`), per change of the sides that wait (`waiting`: `bid`,
  `ask`; A decision, step 4), per steer version (`steer`: `seq`, `bid`, `ask`,
  each side's numbers, budgets in USDC and SOL, `limit` in USD, null for none, the `requote_steps` and
  `min_action_gap_ms` in force under it, `requote_taken` (null for none), `range`: `min` and `max` in USD, null
  for no limit, and `stop_after`: `id`, `usdc` and `sol`, null for none), per
  steer refusal (`steer_refused`: `reason`), per change of the count
  (`stop_after`: `id`, the amounts in force `usdc` and `sol` (null for no
  limit), `paid` and `got` in USDC, `bought` and `sold` in SOL, `used_up`:
  `bid` and `ask`, and `done`; Total amounts), and per
  start and end of the `range` suspension (`range_pause`, `range_resume`:
  `centre` in USD, `range`, `pause_steps` = near and `resume_steps` = resume,
  both null when no side has a count > 0);
- `fills.jsonl`: one line per fill, written when its last horizon passes or at
  the end: side, price, quantity, F and m_v at the fill, and per horizon the
  markouts or `missing`;
- `equity.jsonl`: at the equity cadence (Constants) and at the end: phase, I, cash, F, R, age(R), B,
  pnl, open orders, the venue touch, the account's SOL and USDC;
- `summary.json` at the end: reason, `requote_by` (null in Ladder mode),
  `reference`, fills, volume
  and notional by side, rebates, commission, network fees, transactions,
  submits, requotes (one per side requoted, by either mode), modifies
  (orders), modify transactions (calls), modify rejects (`OrderModifyRejected`
  and `OrderModifyDenied`, time-outs aside), modify time-outs
  (`OrderModifyRejected` with reason `INFLIGHT_TIMEOUT`), cancels, cancels
  refused (time-outs aside), cancel time-outs (`OrderCancelRejected` with
  reason `INFLIGHT_TIMEOUT`), mass cancels (submits, requotes, modifies,
  cancels and mass cancels count calls, one that failed or was denied
  included; transactions do not), pauses, fair-value gap pauses,
  stale suspensions,
  rejected, denied, pnl split (total, spread at fill, markout, fees), the
  orders outstanding at the end, the node's end, `log_dropped`, `log_flushed`,
  in `dry-run` the tuning summary, and in Ladder mode `ladder`: `lists` (sent:
  a list whose call failed, or that the node denied whole, is not), `quotes`
  (theirs), `lists_refused` (refused whole), `steer_versions`,
  `steer_refused`, `range_pauses` (the `range` suspension's starts).

**Tuning summary** (`dry-run`): `tuning` in `summary.json`, and
`TUNING <json>` on stdout before the last line. Percentiles are nearest-rank.

- `decisions`: the decisions that priced quotes (trading, neither paused nor
  stale);
- the longest and the 99th-percentile gap between venue quotes (arrival
  times) and between the reference samples the decisions saw (receive
  times), s;
- the median venue spread (a_v − b_v) / m_v · 10⁴ over the venue quotes;
- the shares of decisions whose desired bid ≥ b_v, and whose desired ask ≤
  a_v;
- the range of B over its updates;
- pauses by kind: reference move, fair-value gap, stale;
- `requotes_live`: the requotes a live run would have sent (one per side): the
  action table run on each side, in the config's `requote_by`, with every
  submit, cancel and modify answered at once, no fill, and both sides none at
  each mass cancel a live run would send;
- `requote_transactions_live`: the transactions those requotes take: by
  `cancel`, the cancel and its replacement's submit; by `replace`, one per
  modify call (one side or both);
- `modifies_live`: the orders those modifies replace.

In Ladder mode, no decision enters `decisions`, the two shares or the three
`*_live` counts.

The strategy queues each line of the three `.jsonl` files, and each write of
the count's file (Total amounts), into a bounded queue
(the run log queue, Constants) and never waits on it; a writer thread writes
and flushes each line. A full queue drops the line and counts it
(`log_dropped`), and so does a write that fails. At the end the process waits
at most the writer wait (Constants) for the writer to write what is queued
and flush (`log_flushed`: it did, and no write or
flush failed).

A `dry-run` or `run` whose config or whose count's file is refused writes the
refusal to stderr and exits 2. The last stdout line of every other `dry-run`
and `run` is
`QUOTER <reason> pnl_usd=<x> fills=<n>`, followed by ` log_dropped=<n>` when
n > 0, by ` summary=unwritten` when `summary.json` could not be written and by
` count=unsaved` when the last write of the count's file is not in it (stderr
names the file);
exit 0 iff the reason is `duration` or `interrupted`, nothing is outstanding
at the end, the node stopped clean, the summary was written and the last write
of the count's file, if any, is in it. A run that
ends before its run directory or its node exists prints
`QUOTER error pnl_usd=0 fills=0` and writes no summary.

**Config:** one TOML file, every key in [`config/example.toml`](config/example.toml),
which is a dust setup. Required, no default: `quantity_sol` (without a `[ladder]` table; ≥ 0.02, the venue's least minimum order, Constants; a side under the minimum at its price has no order, Sizes),
`target_sol`, `band_sol` (> 0, ≤ `target_sol`), `loss_total_usd`,
`loss_hour_usd`, `rebalance_max_sol`, `duration_s` (each > 0). `exit_wait_s`
and `pause_window_s` are at most 86 400 s, `tick_ms` and `min_action_gap_ms`
at most 86 400 000 ms, every key in SOL at most 10⁹.
Every number is finite; `requote_steps` and `tick_ms` are at least 1;
`skew_bps`, `warmup_s` and `pause_calm_s` are ≥ 0; every other key in
seconds, bps or USD is > 0. `compute_unit_limit` (1 to 1 400 000),
`priority_fee_microlamports`, `blockhash_refresh_ms` (0, or 100 to 2 500),
`signature_poll_interval_ms` (at least 100) and
`skip_preflight` (a bool, default false) are the
adapter's execution-config keys of those names (the root README owns what
they do), given to the execution client of `run`, the adapter's defaults when
absent; L less the base fee (Profit and loss) is at most the priority fee
ceiling (Constants). `rebalance` and `cancel-all` send at the adapter's
defaults. `commitment` and `data_commitment` (`processed`, `confirmed` or
`finalized`; `confirmed` when absent) are the execution client's
`commitment`, for `run` (the level of its reads, of its log subscription
and of its first send's preflight; the root README, "Execution client
settings"), and the data client's `commitment` (its quotes), for `dry-run`
and `run`. The adapter refuses `commitment = "processed"` when `run`
connects; the quoter adds no check of its own. `rebalance` and
`cancel-all` take the adapter's defaults for both. Measured on mainnet on
2026-12-18 on the venue's endpoint over 15 minutes: a log notification at
`finalized` arrived a median 6 ms after the one at `confirmed` (p90 23 ms;
9,644 transactions seen at both), and none was missing at either. A sent
transaction's outcome, and a fill of a resting order, are
learnt from the transaction's log notification when it has a slot and its
log is not cut or empty (or, for the outcome, it has an error);
`signature_poll_interval_ms` is how long after its send a transaction no
notification has resolved has its first status read, and the pause between
two of them after, which go on until its outcome is known; a log
notification of the transaction ends that pause early. It also spaces the
hint's `getTransaction` reads of a notified transaction whose notification is
not applied as it is, after their first four, 20 ms apart, and the hand-overs
of the take-off wait: at most `execution::HINT_ATTEMPTS` − 1 of the first and
`execution::HINT_ATTEMPTS` of the second (the root
README, "Execution client settings"; the module doc of
[`src/execution.rs`](../../src/execution.rs), Fill path). A shorter interval lets `run` learn a transaction's outcome sooner
when no notification brings it; it also gives a fill's own event less time to arrive
before a cancel or a replace that took the order off with less left than the
execution client held is applied as it is, and the hint less time to read a
notified transaction before leaving it to the scan.
An unknown key, a missing required key or a value
out of range refuses the file. A file that is not TOML of these keys is refused by its path, the line
and column where it fails and toml's message; no line of the file is
printed.

**`[ladder]` table** (Ladder mode; every key in
[`config/ladder.toml`](config/ladder.toml), a dust ladder): `steer_file` (a
path, not empty; optional), `steer_poll_ms` (10 to 60 000 ms, default 100),
and the tables `[ladder.bid]` and `[ladder.ask]`, each of `near`, `far`,
`tilt`, `count` (whole numbers) and `budget` (the bid's in USDC, the ask's in
SOL), every one required, refused as Numbers refuses them. With the table,
`quantity_sol`, `half_spread_bps`, `skew_bps` and `requote_by` are refused
(`<key> is not read in ladder mode`) and `quantity_sol` is not required; every
other key is read as without it. The steer file is a JSON document of the
same shape, `{"seq": <u64>, "bid": {near, far, tilt, count, budget}, "ask":
{…}, "requote_steps": <u32>, "min_action_gap_ms": <u64>, "requote_taken":
<orders>, "range": {"min": <USD>, "max": <USD>}, "stop_after": {"id": <u64>,
"usdc": <USDC>, "sol": <SOL>}}`, the last five, each price of `range` and each
amount of `stop_after` optional (null is absent), the first two of them within
the bounds of the config's keys of those names, `requote_taken` as Mark says,
`range` as Price range says and `stop_after` as Total amounts says, every other
field required, an unknown one refused.

**Seams** (the library `deriverse_quoter`). A binary calls
`run_cli(argv, Seams { reference, gate })`; `drv-quoter` passes
`Seams::default()`.

- `trait Reference`: `add_clients(builder)` (the data clients it needs in the
  node; `dry-run` and `run` only), `quote_subscriptions()` (`(instrument,
  client)` pairs the strategy subscribes at its start), `on_quote(quote)`
  (Reference, above), `latest()` (the latest
  `RefQuote { bid, ask, recv_ns, ts_ns }`), `name()` (in the start line and the
  summary). The strategy reads R only through `latest()`. A panic in
  `on_quote` or `latest()` stops the run (Stops, Invariant 9).
  Default: `HyperliquidPerp`, which adds `HyperliquidDataClientFactory` with
  `HyperliquidDataClientConfig::default()` (mainnet, no key) under the
  default reference's client id and subscribes its instrument on it
  (Constants).
- `trait QuoteGate`: `admit(&Proposal) -> Admit { bid, ask }` (Gate, above).
  Default: `AdmitAll`.

**Ladder** (the library's module `ladder`, which uses neither the adapter nor
NautilusTrader): `draw(centre, bid: Side, ask: Side, venue: Venue, step_at:
&dyn Fn(i64) -> i64, min_at: &dyn Fn(i64) -> i64) -> Result<Drawn,
DrawError>` (Ladder, above; `step_at` is σ, `min_at` is m); `Side { near,
far, tilt, budget, count }`; `Venue { price_step, size_step, min_size,
asset_decs, crncy_decs }` (`min_size` is z_min); `Drawn { quotes, dropped,
moved }`, `quotes` and `dropped` each a list of `Quote { side, price, size }`,
`moved` a list of `Moved { side, from, to }`, side `BID` (0) or `ASK` (1), the
venue's; `DrawError` `TooManyQuotes(sum)`, `Tilt(t)`, `Levels { near, far }`,
`Step(step)`, `NoPrice`, the refusals of Ladder; `levels(near, far, count)`,
`level_price(centre, side, level, step)` (held to `i64`'s bounds) and
`shares(budget, n, tilt)`, its formulas; `check_numbers(bid, ask)`, its
refusals that precede the levels.

**Ladder mode** (the library's modules `ladder_mode`, `ladder_list`, `stand`,
`keep`, `range`, `stop_after` and `steer`; Ladder mode, above): `ladder_mode::draw_ladder(&Inputs) -> Drawing`
(a decision's steps 1 to 3; `Inputs { centre, venue_bid, venue_ask,
venue_bid_size, venue_ask_size, own_bid, own_ask, inventory, band, balances,
left, numbers }`, `left` what each side may rest, `Drawing { centre, step,
stands, budgets, counts, quotes, dropped, crossing, too_far, withheld, error }`), `caps`, `funds_one` (whether a
budget funds one quote of a side), `nearest`, `withhold`,
`out_of_reach_whole` (a side's quotes all too far), `level_of` and `ladder_line`
(the `ladder` event); `stand::Stand` (Limit: `new`, and `steps_to`, the steps a
side moves) and `stand::stands`, both sides';
`ladder_list::ListState` (List state; `act` gives step 5's `Act`: `None`,
`MassCancel` or `Send(Trigger)`); `keep::partial` and `keep::whole` (Orders
that stay, and a list that keeps none); `range::Range`, `range::Lines` (near and
resume) and `range::RangePause` (`judge`: Price range); `stop_after::StopAfter`
(the amounts and their id), `stop_after::Tally` (the count: `take`, `fill`,
`left`, `judge`, `line`), `stop_after::count_file` and `stop_after::saved` (its
file); `steer::SteerReader` (the steer file's thread: `start(path, poll)`, `latest()`, `drain()`), `steer::parse_steer`,
`steer::read_steer`, `steer::Watch` (one read's rule); `config::Numbers`
and `config::LadderConfig` (the table, validated).

## Invariants

1. Nothing is sent before the start check passes but the mass cancels of
   `--cancel-resting`.
2. Without a `[ladder]` table, a bid of `run` is below the touch's ask and an
   ask above its bid, the strategy's own live orders included.
3. Without a `[ladder]` table, no bid when I ≥ T + W, no ask when I ≤ T − W;
   a filled order moves I at most to its edge, except by `replace`, where a
   fill of the old order that races the replace (the root README,
   "Replacing quotes") lets I pass the edge by at most that fill, under one
   order's quantity.
4. Without a `[ladder]` table, one action (submit, cancel or modify) per side
   per `min_action_gap_ms` except the submit that completes a requote; a
   two-sided modify never asks a bid at or above its ask.
5. No order is sent before the basis warms or after a stop.
6. Every stop of `run` after the start check has passed sends a mass cancel,
   or says in its detail that none could be sent (Exit).
7. `manage_stop` is off: no stop path sends a market order.
8. No code of this crate prints or logs a keypair's content, and none reads
   the file `--keypair` names: its path goes to the adapter's config and
   loader, and into the removal commands printed and written to
   `summary.json`.
9. A panic or error in a strategy callback, a `Reference`'s `on_quote`
   included, ends in the exit of rule 6.

With a `[ladder]` table (Ladder mode):

10. A list places 1 to 32 orders and leaves at most 32 on the book; at most
    one list is in flight; no list is
    sent while a suspension holds, during the exit, or within its gap (A
    decision, step 5) of the last list or mass cancel. No mass cancel waits
    longer than the config's `min_action_gap_ms`, but the exit's over an
    order the last one covered.
11. With no list in flight and no fill booked since the resting ladder's
    list was sent, a side filled whole leaves I inside [T − W, T + W]; a
    fill booked after a list is sent makes the next decision outside the
    action gap send a list drawn on I after the fill; when the resting
    ladder's list has a mark, only a fill that brings a side to its mark, or
    leaves one resting more than it may or able to take I outside, does, and
    no list is sent that would place nothing (Orders that stay).
    While a side that rests, filled whole, would take I outside, that gap is
    at most the config's.
12. In `run`, at the decision that sends a list, each of its sides is at
    most half of the account's total balance of its currency: the bids' Σ
    size · price in USDC, the asks' Σ size in SOL.
13. The node's thread reads no file for the steer file: its thread alone
    does.
14. A steer file refused, or removed, changes neither the numbers, settings,
    range and amounts in force nor what rests.
15. No quote of a list is at or through the venue's opposite touch as last
    seen but at a side of it that is the strategy's alone: every bid below
    a_v, or at a_v when that side is the strategy's alone; every ask above
    b_v, or at b_v when that side is the strategy's alone.
16. At the decision that sends a list, the bids' Σ size · price is at most
    what the bids may still spend and the asks' Σ size what the asks may still
    sell (Total amounts), over the fills booked by then.
17. Without a `[ladder]` table, no rule of Ladder mode applies: no list, no
    steer file, and the run directory as without it.

## Constants

| Name | Value |
|---|---|
| instrument | `WSOL-USDC.DERIVERSE` |
| default reference | `SOL-USD-PERP.HYPERLIQUID`, data client `HYPERLIQUID` |
| account id | `DERIVERSE-001` |
| trader id, strategy ids | `DRV-QUOTER-001`; `QUOTER-001`, `REBALANCE-001`, `CANCEL-ALL-001` |
| venue minimum order at a price p | 0.05 SOL at p ≤ 50 USDC, 0.02 SOL above (`instr0_min_qty_raw`); measured around 50 USDC (at 49.900, 50.000 and 50.005), not at 20 USDC or less or above 100 |
| base fee of a transaction | 5 000 lamports |
| priority fee ceiling | 100 000 lamports a transaction |
| markout horizons | 5, 30, 300 s |
| equity cadence | 10 s |
| an exit's resend wait (`RESEND_AFTER_NS`) | 5 s |
| run log queue, writer wait at the end | 16 384 lines, 60 s |
| `rebalance` order wait, `cancel-all` wait, their start wait | 480 s, 120 s, 120 s |
| ladder: `MAX_QUOTES`, `TILT_FLAT`, `draw`'s size step | 32, 10 000, 0.000001 SOL |
| Ladder mode: size step, minimum size | 0.000001 SOL, 0.02 SOL |
| Ladder mode: a limited side's reach (`stand::REACH_BPS`) | 800 bps of m_v |
| Ladder mode: part-landed wait (`PART_LANDED_WAIT_MS`) | 1 000 ms |
| `steer_poll_ms`: default, bounds | 100 ms, 10 to 60 000 ms |
| steer file's most bytes (`steer::MAX_STEER_BYTES`) | 65 536 |
| a bid side's most budget (`config::MAX_USDC`) | 10⁹ USDC |

## Acceptance

`cargo test --locked -p deriverse-quoter`: the unit tests beside each module
of `src/`, `tests/mirror.rs` (Ladder mode on a market and on its reflection),
`tests/node.rs` (the quoter in a `LiveNode` over the adapter's scripted RPC) and
`tests/cli.rs` (the binary as a process). Live behaviour:
mainnet runs with [`tools/soak`](../../tools/soak/README.md).

## Delegated

None: no rule of another spec changes. The adapter's behaviour (order mapping,
replace, cancel and mass cancel, fill reports, account state) is the root
[README](../../README.md)'s; the Hyperliquid data client's is NautilusTrader's.

## Scope

In: the five commands above on mainnet `WSOL-USDC.DERIVERSE`, Ladder mode of
`dry-run` and `run`. Out: other instruments, perpetuals, deposits and
withdrawals (a first deposit is `drv-setup init-deposit`), restart recovery of
a run's state other than the count of Total amounts, any change to the adapter, a list sent while an earlier one is
in flight, a rule that changes a ladder's numbers by itself.

## Build

A member of the repository's Cargo workspace, built as the root README's
"Build and test" states:

```sh
cargo build --release --locked -p deriverse-quoter
```

`nautilus-hyperliquid` is a dependency with its default features off: its
default `high-precision` would switch `nautilus-model` to 128-bit values for
the whole build, and `src/lib.rs` refuses to compile so. The Hyperliquid data
client reads a private key from `HYPERLIQUID_PK` when that variable is set and
builds a signer from it. `drv-quoter` takes no Hyperliquid key: `dry-run` and
`run`, the two commands that add that client, end in error at the node's
build while the variable is set (`rebalance` and `cancel-all` add no
Hyperliquid client and run with it set).

The Hyperliquid client's signing stack locks `crypto-bigint` 0.5
(RUSTSEC-2026-0387: timing variability in arithmetic meant to be
constant-time, on secret integers; no fixed version satisfies its dependent).
`drv-quoter` gives that code no secret: its default `Reference` adds the data
client alone, without a key. The repository's `deny.toml` ignores the advisory,
with that reason. A program that hands `run_cli` another `Reference`, or adds
the Hyperliquid execution client, decides what that stack signs.

## Measured on mainnet

What the quoter measured on mainnet, in basis points of the volume it traded:

- The run these figures come from: 2026-12-11, 4.0 hours of quoting,
  `requote_by = "replace"`, orders of 0.15 SOL around a holding of 0.75 SOL,
  740 fills, every one as maker.
- Profit and loss, total: −1.79
- Spread at fill: +1.20
- Markout: −1.28
- Commission and rebates: +0.11 (maker rebates)
- Network fees: −1.83

The compute units its transactions used on 2026-12-13, over 657 that landed
and succeeded at limits of 400 000 and 40 000: a cancel at most 6 573, a mass
cancel of up to two orders 9 446, a post-only submit 18 593, a replace of one
order 19 853 and of two orders 24 333.

The same day, with quotes 3% from the touch so that nothing filled, 62
transactions asking 40 000 units at 10 000 micro-lamports a unit landed 3.3
slots after their blockhash read on average and 0.55 of the way through their
block, against 3.4 slots and 0.46 for 114 at the defaults, each paying the
same 5 400 lamports: no difference beyond chance, on a quiet market. Four
asking 40 000 units at 10 001 paid 5 401 lamports each.
