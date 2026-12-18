# Deriverse adapter for NautilusTrader

This is a venue adapter that lets [NautilusTrader](https://nautilustrader.io)
trade on [Deriverse](https://deriverse.io).

> This is an independent community project. It is not affiliated with, endorsed
> by, or supported by Nautech Systems Pty Ltd or the official NautilusTrader
> project.

If you already run a Nautilus trading system and you want it to see Deriverse
market data, this crate is the piece that connects the two. You add it to your
node, point it at a Solana RPC endpoint, and your strategies start receiving
Deriverse quotes like they would from any other venue.

## Nautilus

**[NautilusTrader](https://nautilustrader.io)** is an open-source algorithmic
trading platform — you write a strategy once, backtest it on historical data,
and run the identical code live. It is written in Rust with a Python API.

New to it? Start with the
[documentation home](https://nautilustrader.io/docs/latest/) and the
[getting-started guide](https://nautilustrader.io/docs/latest/getting_started/).
The [concepts section](https://nautilustrader.io/docs/latest/concepts/) explains
the moving parts, and
[architecture](https://nautilustrader.io/docs/latest/concepts/architecture)
explains where an adapter like this one fits.

### Setting up Nautilus

This adapter is an addition to a working Nautilus install, not a standalone
program. Get Nautilus running before you come back here:

- **[Installation guide](https://nautilustrader.io/docs/latest/getting_started/installation)**
  — covers pre-built wheels, the Nautech package index, and building from
  source.
- **[Live trading concepts](https://nautilustrader.io/docs/latest/concepts/live)**
  — this adapter only runs in a live node.
- **[Rust API reference](https://nautilustrader.io/docs/rust-api-latest/)** —
  this adapter is Rust-only, so this is the reference you will actually use.

## Deriverse

**[Deriverse](https://deriverse.io)** is a non-custodial, fully on-chain
central limit order book on Solana, for spot and derivatives. "Fully on-chain"
is the important part and it shapes everything below: there is no exchange
server, no REST API, and no API key. The order book *is* a Solana account, and
placing an order *is* a Solana transaction signed by your own wallet. Nobody
takes custody of your funds.

Start with the **[Deriverse User Guide](https://deriverse.gitbook.io/deriverse-v1)**
— it explains the platform from a trader's point of view:
[onboarding and account activation](https://deriverse.gitbook.io/deriverse-v1/onboarding-and-account-activation),
[deposits and withdrawals](https://deriverse.gitbook.io/deriverse-v1/deposits-and-withdrawals),
and [working with orders](https://deriverse.gitbook.io/deriverse-v1/working-with-orders).
Reading those three will tell you what your strategy is actually doing when it
talks to this venue.

For protocol-level detail the user guide does not cover — program IDs, account
layouts, instruction encoding — the reference is the venue's own TypeScript
SDK, [`kit`](https://github.com/deriverse/kit), with
[`kit-example`](https://github.com/deriverse/kit-example) as a short worked
project. There is no hosted API reference. Also worth a look: the
[Deriverse site](https://deriverse.io) and the
[whitepaper](https://github.com/deriverse/Whitepaper).

### Worth knowing

- **Price band.** Limit orders must be priced within roughly ±9.375% of a
  mid-anchored reference price (the venue's `MAX_DEVIATION`, measured
  empirically). Outside that, the venue rejects with `InvalidPrice` (custom
  error 131).
- **No size clamping.** Selling more than your available balance is rejected
  outright with `InsufficientFunds` (custom error 132) — the venue will not
  silently reduce your order to fit.
- **Self-trade prevention.** The venue rejects any order that would match
  against your own resting orders. Worth knowing if you run more than one
  strategy on a single wallet — they share an account, and they will reject
  each other.
- **Spot only, for now.** The venue's own documentation confirms perpetuals
  are not yet live.
- **Finality is a Solana concern.** An order is not live until its transaction
  confirms. Fees, priority fees and confirmation latency behave like any Solana
  transaction, which is why this adapter exposes compute and priority-fee
  settings.
- **Token decimals.** WSOL carries 9 decimals and USDC 6 (instrument 0's
  mainnet capture, `tests/fixtures/instr0_kit_decode.json`), and the venue
  admits 4 to 9 (`drv-models` `MIN_DECS_COUNT` / `MAX_DECS_COUNT`;
  `drv-errors` `InvalidDecsCount`, custom error 289). This adapter caps a
  currency's precision and an instrument's size precision at 9
  (`token_currency` in `src/common/symbol.rs`, `instrument_from_meta` in
  `src/data.rs`). The cap does not refuse: past 9 decimals, Nautilus would
  banker's-round the extra digits away. The venue's bound keeps it from
  engaging.
- **Listing is permissionless.** Any wallet can list a spot instrument. The
  venue's `new_instrument` instruction takes one signer, any client, and
  records it as the instrument's `creator` (`drv-models`
  `InstrAccountHeader`: "can be any client"); only a pair with the venue's
  DRVS token needs the admin (`drv-errors` `NonAdminDrvsInstr`, custom error
  287). This adapter names a token outside its curated mint-to-ticker table
  (WSOL, USDC, USDT and cbBTC) `MINT` plus the mint's first four characters
  (`ticker_for_mint` in `src/common/symbol.rs`), so two listed mints that
  share those four characters get one ticker. The venue directory drops every
  instrument whose symbol another instrument also builds, with a warning
  naming both, so each instrument it holds has its own `InstrumentId`. The
  account-state read logs a warning when two tokens share a currency code.
- **The trading fee scales with volatility.** A taker pays `spot_fee_rate` ×
  `FEE_RATE_STEP` × `day_volatility` of the trade's value, in the quote
  currency. The first is the instrument's raw rate, the second the venue's
  step of 0.0005, the third the instrument's own volatility figure
  (`drv-models` `InstrAccountHeader.spot_fee_rate` and `.day_volatility`,
  `FEE_RATE_STEP`). The models hold the three values and not the formula:
  it is measured. On mainnet instrument 0 (WSOL/USDC) on 2026-11-30, a rate
  of 4 and a volatility of 0.0330 make 0.66 bps, and the fee logged by each
  of 45 taker transactions in slots 475,938,990 to 475,939,041 was 0.657 to
  0.666 bps of its fills' value. Instrument 0 carries neither fee flag
  (`ZERO_FEES`, `FIXED_FEES` with `fixed_fee_rate`); an instrument that
  does, and a client with a fee prepayment, were not measured. The rate in
  force is those two fields of the instrument account. What an order paid
  is the commission on its last `OrderFilled`, read from the transaction's
  own `SpotFeesReport`.
- **A fill's last few units can be priced far from the book.** When an order
  fills in parts, the venue can report a remainder of a few raw units at a
  price of its own. Seen on mainnet on 2026-11-30: a 0.02 WSOL buy limited at
  73.18 filled 0.019999991 at 72.46 and 0.000000009 at 111.111111111, which
  is one raw unit of USDC over nine raw units of WSOL (the IOC buy in
  [CHANGELOG.md](CHANGELOG.md)). The adapter reports each fill with the price
  of the venue's own fill report (`drv-models` `SpotFillOrderReport.price`),
  so a strategy can see a dust fill beyond its limit. That order's average
  price moved by less than 0.0001%.
- **Private mode.** The venue's root account has its private-mode flag set
  (`drv-models` `RootState.mask`, `root_mask::PRIVATE_MODE`; read on mainnet
  2026-11-30), and has had it since the root was created: the
  `new_root_account` instruction that created it on 2025-11-30 carries
  `private_mode = 1` (`NewRootAccountData`), and the models hold no
  instruction that sets the flag later, only `TerminatePrivateMode`. While
  it is set, the venue's kit adds the private-clients account to a deposit
  (`buildDepositInstruction` in `kit` `src/engine/instructions.ts`). A first
  deposit needs neither that account nor a place on that list: `drv-setup
  init-deposit` sends no such account, this adapter's own first deposit
  landed that way on 2026-08-10, and a first deposit simulated on 2026-11-30
  from a funded wallet outside the list succeeds with the account and
  without it. What the flag does gate is not in the models or the kit.

## What the adapter does today

Because Deriverse has no gateway, this adapter speaks Solana directly:

| Concern | How it works |
|---|---|
| Market data | Solana RPC `accountSubscribe` on the instrument account |
| Orders | Signed v0 Solana transactions, built and signed locally |
| Fills | Decoded from transaction logs, as the log notification of the transaction carries them: your order's own transaction, and for a resting order the transaction that filled it. A notification with no slot, or one of a transaction that did not fail whose log is cut or empty, is read again with `getTransaction`; with no notification, your transaction is confirmed by signature polling |
| Byte layouts | Taken from the venue's own [`drv-models`](https://github.com/deriverse/drv-smart-contract-common) crate — never re-declared here |

**Status — please read before planning around this.**

| Surface | Status |
|---|---|
| Transport substrate (`rpc/`, `decode/`, `tx/`) | **Live-proven on Solana mainnet** — golden-gated signing, live soak, live order round-trip |
| Market-data client (`data.rs`, `factories.rs`) | **Live-proven on Solana mainnet**, wired into Nautilus |
| Order execution **through Nautilus**, spot IOC orders | **Live-proven on Solana mainnet**. See [Execution](#execution) below |
| Resting orders (GTC LIMIT, post-only), their cancel and mass cancel | **Run on Solana mainnet, through the client and inside a node.** The order is sent and rests, a cancel is a transaction, a fill by another trader's order is reported to the node, the order status reports state the client's table of resting orders, and a client that connects reads the orders the wallet has resting. See [Execution](#execution) below for what ran and what did not |
| Replace of resting orders (`modify_order`, `modify_orders`) | **Run on Solana mainnet, through a tool and inside a node.** One transaction, the venue's quote replace, for up to 12 resting orders of one instrument, all or none. On 2026-12-11 the instruction ran through `drv-spot-order replace` (one and two quotes, an ask before a bid, post-only, a quantity up and down, a bid locking the whole balance, and its refusals: 175, 132 and 323 at preflight), a strategy moved a bid and an ask through `drv-node rest-replace`, and two four-hour runs of two-sided quoting moved orders 6,718 times in 5,167 replace transactions. A replace of more than two orders has not run on mainnet. See [Replacing quotes](#replacing-quotes) below |
| Replace of every resting order by a list (`submit_order_list` with `deriverse_mass_replace`) | **Run on Solana mainnet, through a tool inside a node.** One transaction, the venue's mass replace (instruction 88), takes off every order the wallet has resting on the instrument and places a list of up to 32 post-only orders. On 2026-12-18 `drv-node rest-ladder` placed a ladder of 16 bids and 16 asks in one transaction (accepted 0.39 s after the submit), replaced it by another 32 in one transaction (the 32 old orders cancelled and the 32 new accepted 0.54 s after the submit), sent a list holding one order under the venue's minimum, which the endpoint refused at preflight with error 130 (`custom program error: 0x82`) while the resting ladder stayed as it was, and removed everything with one mass cancel; after each step the venue's account held exactly the orders the node reported, order ids included; no order was filled. Not run on mainnet: a fill of a ladder order, a list sent while another is unanswered, and a refusal after landing. See [Replacing a ladder](#replacing-a-ladder) below |
| Reduce-only | **Not implemented** — denied locally, nothing sent |
| Dropping a quote subscription (`unsubscribe_quotes`) | **Not implemented** — a subscription stays fed, and is fed again after every reconnect, until the client is reset |
| Perpetual futures | Fixture-proven, waiting on the venue's perp launch |
| Python bindings | Not started |

What `submit_order(...)` does today: for a spot instrument, a LIMIT order
whose time in force is IOC, or a MARKET order whose time in force is IOC or
GTC (Nautilus's default for MARKET), reaches Deriverse as an IOC — the
`ExecutionClient` builds and signs a Solana transaction, sends it, and
resolves the fill (or non-fill) from that transaction's own logs. A LIMIT
order whose time in force is GTC is sent to rest, post-only as the venue's
maker-only order type: the status table above says where resting orders
stand. Everything else a strategy might try — a LIMIT order
with any other time in force, post-only on an order that does not rest,
reduce-only, a MARKET order with any other time in force, `quote_quantity`,
or an instrument that is not spot — is denied locally, before a transaction
is ever built: one `OrderDenied`, with no `OrderSubmitted` before it. The
reason opens with Nautilus's own denial code (`UNSUPPORTED_POST_ONLY`,
`UNSUPPORTED_REDUCE_ONLY`, `UNSUPPORTED_TIME_IN_FORCE: FOK`, …), so
`on_order_denied` handles it as it handles any other venue's. The
[`execution` module's doc comment](src/execution.rs) is the exact mapping:
every outcome, its Nautilus events, and what gets logged.

The transaction layer underneath — `tx`, `rpc`, `decode` — is also a
complete, directly usable Rust API in its own right, independent of
Nautilus: build an order, sign it, send it, confirm it, decode the result.
It is what `drv-spot-order` and the `ExecutionClient` both call.

Verified current as of 2026-12-01: the golden instruction fixtures regenerate
byte-identical under `@deriverse/kit` `1.0.77`, and the on-chain program
itself, as the venue last changed it at slot 475,835,000 (2026-11-30 16:49
UTC), was exercised by real (not simulated) transactions in the mainnet run
described under [Execution](#execution) below. On 2026-12-02 that program had
not changed, and release 0.1.1 was run against it without a fill. On
2026-12-04 it still had not changed, and release 0.1.2 was run against it the
same way. On 2026-12-06 it still had not changed, and release 0.1.3 was run
against it the same way. On 2026-12-09 it still had not changed, and release
0.2.0 was run against it, again without a fill. Releases 0.2.1 and 0.2.2 were
run against it the same day, the same way. On 2026-12-11 it still had not
changed, and release 0.3.0 was run against it the same way. On 2026-12-13 it
still had not changed, and release 0.4.0 was run against it, again without a
fill.

The account, log and instruction layouts are `drv-models` `v0.2.84`
(2026-11-25), read against `v0.2.74` on 2026-12-04: no struct, account type,
log tag, mask bit or error code the adapter uses differs between the two tags.
`@deriverse/kit` was still at `1.0.77` that day; the fixtures were not
regenerated in that reading.

## What the adapter trusts

The adapter trusts the RPC endpoint you configure. Everything it knows about
the venue is read from that endpoint, and orders are built from what it reads:
none of it is checked against a second source. Point it at an endpoint you
would trust with the wallet.

A hostile or faulty endpoint can:

- **scale an order's quantity.** The quantity on the wire is the order's
  quantity times ten to the power of the token decimals the endpoint reports;
  a deposit's amount is scaled the same way.
- **point a symbol at another market.** The directory read at `connect`
  decides which instrument, and which of its accounts, `WSOL-USDC.DERIVERSE`
  names.
- **move a MARKET order's price bound.** The bound is `market_slippage_bps`
  away from the top of a book read from the endpoint at submit.
- **forge outcomes and balances.** Fills, cancels, rejects and the account
  state are decoded from the statuses, logs and accounts the endpoint returns.
- **forge outcomes and fills from the log stream.** The log subscription on
  `ws_url`'s endpoint, at the client's `event_commitment` (its `commitment`
  by default), is a source of outcomes and fills as `rpc_url`'s reads are.
  A notification with a slot and log lines with no `Log truncated` marker, or, of a pending transaction
  of yours, with a slot and an error, is used as it is, with no read of the
  transaction: of your transaction, it is its outcome; of another party's,
  the fills of yours it holds are applied. A hostile `ws_url` endpoint can
  forge them; when `ws_url` and `rpc_url` are on two hosts, the endpoints
  you trust are both.
- **defeat the operator tools' spend caps.** `drv-setup`, `drv-spot-order`,
  `drv-exec-live` and `drv-node` each cap a run's spend in USD, and work the
  amount out with a price and token decimals read from the endpoint.
- **blind the feed.** A far-future slot, named in an account notification or
  in a snapshot read, makes every later quote and snapshot of that instrument
  look stale, and the health flag does not see it.
- **stop the sends.** A `lastValidBlockHeight` above the chain's in one
  blockhash read makes every later blockhash read as expired: each transaction
  is refused before its send, for the life of the execution client. A reply
  whose `lastValidBlockHeight` is above its own `context.slot` + 150 is
  refused as no blockhash read; a block height runs millions below its slot
  on mainnet, so a reply wrong in that one field by less than that gap, or
  wrong in both fields, still stops the sends.
- **wrap the order table's arithmetic.** An order's quantity is an `i64` read
  from the endpoint's accounts and logs. The client refuses an order-state
  read that holds an order entry below zero or one order twice, and does not
  bound a quantity from above: a forged quantity near the `i64` range wraps
  the table's sums in a release build (a wrong status report, a modify
  denied), and in a build with overflow checks panics them under the table's
  lock, after which the client answers no command.
- **book an earlier process's transaction to a new order.** The record of the
  signatures sent lives in the process, and a new process holds none of an
  earlier one's. When the endpoint serves the new process a blockhash it served
  the earlier one, an order with the same parameters signs the earlier
  transaction's bytes; a status read of that signature can find the earlier
  transaction, whose logs are then read as the new order's: its acceptance
  and its fills.

It cannot:

- **add or change a signer.** Your wallet is the only signer of every
  transaction; no account read from the endpoint is marked as one.
- **change the program.** The program id is your config's, or the mainnet
  default.
- **add an instruction.** The instructions are built locally: two for the
  compute budget and one for the venue, and one memo that names this software
  when you set `memo_tag`.
- **make one submit sign twice.** One `submit_order` is one signature; a
  resend carries the same signed bytes.
- **break a log line or drive your terminal with a control character.** Every
  control character (Unicode category Cc, the C1 range included) in text the
  endpoint sends is escaped before that text reaches an error, a reject
  reason or a log line, and the text is cut at 16,384 characters (an HTTP
  error body at 200). The line and paragraph separators (U+2028, U+2029) and
  the bidirectional format characters are not escaped: a viewer that honours
  them can still be misled.

An order event comes from the log notification of its transaction, at the
execution client's `event_commitment`. With `event_commitment = Processed`
(below a `commitment` of `Confirmed`), an order event reports a transaction
the endpoint's node has processed and the cluster has not confirmed.
Measured on mainnet on 2026-12-18 on the venue's endpoint, over 10.3 hours and
264,797 transactions of the venue program on two subscriptions: a notification
at `processed` arrived a median 0.16 s before the one at `confirmed` for the
same transaction; and once, when the cluster skipped four slots, the
`processed` subscription had notified seven transactions in two of them: two
never landed (one of the two had succeeded in the skipped block), four landed
in a later slot with the same result, and one that had succeeded in the
skipped block landed failed. The timing of this client's own order events at
`processed` has not been measured. Nothing takes such an event back. When the block of a transaction
it reported is dropped:

- the order events and fills sent stand;
- a notification of the transaction at another slot, while the client holds
  its signature as resolved or applied, gives nothing and logs one `error`
  line, `[log:renotified]`, naming the signature and both slots;
- the periodic order-state read corrects the table: an order accepted whose
  transaction never lands is taken off with one `error` line and no event,
  and the node's order stays as last reported; an order reported canceled
  or replaced is put back, with an `OrderStatusReport` under its old venue
  order id, of an order the node holds canceled or moved to the new one,
  and a replace's new order is taken off as an accepted one is; a fill that
  never lands is undone, and the order's report then states less filled
  than the node booked;
- once that read has settled, the client holds the signature no more: the
  history scan applies your own transaction where it lands later, and the
  log subscription another trader's fill of your order, so the node can
  receive a second `OrderCanceled` or `OrderFilled` for one order. A
  NautilusTrader 0.69.0 node publishes nothing of a second `OrderCanceled`
  of an order it holds canceled, keeps a fill it booked when a report states
  less filled, and books a second `OrderFilled`: one fill counted twice
  (`tests/node_resting.rs`, the tests named `pinned_…`);
- a rejection stands: when its transaction lands and succeeds, an order it
  placed comes back from the order-state read as an order the node does not
  know, and a cancel it made is applied by the scan, `OrderCanceled` after
  its `OrderCancelRejected`;
- the next account read corrects the balances.

Five things read from the endpoint go into a transaction as read, unchecked by
the adapter: an instrument's `maps_address`, its lookup table (the address and
the members) and, for a deposit, a token's `vault`, its `mint` and its
token-2022 flag, which picks the token program. The venue's program checks
them. Its source is not public, so this is measured: on 2026-12-02, against
the program as the venue last changed it at slot 475,835,000, transactions
built by this crate with one account changed were simulated (none was signed
or sent). The same order and the same deposit, unchanged, simulate without
error.

| What is wrong | The program |
|---|---|
| `maps_address` is another instrument's maps account | refuses it: `UnexpectedInstrumentId` (166) |
| `maps_address` is an account the program does not own | refuses it: `InvalidProgramAccount` (143) |
| the lookup table's member list is edited, so that another member is read where the order's lines account belongs | refuses it: `InvalidAccountTag` (247) |
| the instrument account is another instrument's | refuses it: `UnexpectedInstrumentId` (166) |
| a deposit's `vault` is a token account of the same mint that is not the venue's | refuses it: `InvalidTokenOwner` (284) |
| a deposit's `vault` is the venue's vault of another token | refuses it: `InvalidMintAccount` (124) |
| a deposit's mint account is another token's | refuses it: `InvalidMintAccount` (124) |
| a deposit names one token and every account is another token's | refuses it: `DifferentTokenIds` (280) |
| a deposit's token program is the other one | refuses it: `InvalidTokenProgramId` (122) |

So a wrong account of these fails the transaction, at preflight (with
`skip_preflight`, on chain, its fee paid), and moves nothing. Not measured:

- the other accounts of an order, one by one (the two trees, the two order
  accounts, the client-infos account), and a lookup table at another address;
- a deposit whose mint or token-2022 flag is wrong in the token registry
  itself. The adapter then derives your token account from the wrong value,
  and the simulation stops at that account, which the test wallet does not
  have (`UnsupportedTokenProgramId`, 123), before the program's own check of
  the mint;
- a first deposit, which also creates the client accounts, and
  `SpotOrderCancel`;
- any program the venue deploys after that slot. A redeploy is not always
  preceded by a new `drv-models` tag: of its five upgrades from September to
  November 2026, two were not. The slot of its last change is in the
  program-data account.

What the program cannot check, the endpoint still decides: the first four
items of what a hostile endpoint can do, above (decimals, which market a
symbol names, the book a MARKET bound is taken from, outcomes and balances).

A send endpoint (`send_rpc_url`, see "Point it at an RPC endpoint") is a
second endpoint, and it is trusted with less: it reads nothing for the
client. A hostile or faulty one sees every signed transaction before it
lands, and can:

- **drop or delay any transaction.** A dropped one resolves by its expiry
  proof, read from `rpc_url`'s endpoint: a submit `OrderCanceled`, a cancel
  or a replace rejected `DERIVERSE_EXPIRED`.
- **reject an operation it forwarded.** A reply to a first send of 401, 403
  or 429, or one of a status below 500 that holds a JSON-RPC error, rejects
  the operation with the reply's text (`Blockhash not found` apart: below),
  whether or not the endpoint passed the transaction on; one it passed on
  can still land.

It cannot change a transaction (the wallet's signature covers every byte),
and it cannot forge a status, a log line, a balance or a blockhash: every
read goes to `rpc_url`'s endpoint.

Transport:

- `rpc_url` and `send_rpc_url` take `http` as well as `https`, and `ws_url`
  takes `ws` as well as `wss`. On a plain scheme the API key and every signed
  transaction travel in clear, and whoever sits on the path can do what a
  hostile endpoint can. A client built on one logs a `WARN` line that names
  the field and the host.
- The HTTP client honours the proxy environment variables (`HTTPS_PROXY`,
  `HTTP_PROXY`, `ALL_PROXY`, `NO_PROXY`).
- Each HTTP client sends its key header and its requests to its own URL's
  origin only (scheme, host and port): `rpc_url`'s, or `send_rpc_url`'s. A
  redirect to another origin ends the call
  with an error, a redirect from `https` to `http` included. A redirect within
  the origin is followed, ten at most. That holds from `v0.1.3`; the tags up
  to `v0.1.2` follow a redirect to another origin with the key (see "Point it
  at an RPC endpoint").
- Both transports verify the server's certificate: the HTTP client against the
  operating system's trust store, the websocket against the Mozilla root
  bundle built into the binary.

## Adding Deriverse to your Nautilus node

### Data-only

Reading market data needs no wallet, no key and no venue account. Three steps.

#### 1. Depend on the crate

```toml
[dependencies]
deriverse-nt = { git = "https://github.com/cryptomaltese/deriverse-nt-community", tag = "v0.4.0" }
```

The Nautilus crates are the published `0.69.0` line (`2.0.0rc10`) from
crates.io. Your project must resolve `nautilus-common`, `nautilus-core`,
`nautilus-live`, `nautilus-model` and `nautilus-network` to that same version:
the Nautilus Rust crates change their API between `0.x` releases.

Rust 1.100.0 or newer.

A project on the `0.68.0` crates (`2.0.0rc9`, Rust 1.99.1) uses the tag
`v0.1.2`, and reads that tag's README: [CHANGELOG.md](CHANGELOG.md) lists
what 0.1.3 changes.

#### 2. Register the data client

Nautilus builds a live node from a builder, and each venue contributes a
*factory* plus a *config*. Deriverse contributes a data client:

```rust
use deriverse_nt::config::DeriverseDataClientConfig;
use deriverse_nt::factories::DeriverseDataClientFactory;
use nautilus_common::enums::Environment;
use nautilus_live::node::LiveNode;
use nautilus_model::identifiers::TraderId;

let trader_id = TraderId::from("MY-TRADER-001");

let mut builder = LiveNode::builder(trader_id, Environment::Live)?
    .with_name("my-deriverse-node".to_string());

let data_config = DeriverseDataClientConfig::default(); // mainnet defaults

builder = builder.add_data_client(
    None,                                              // use the default client id
    Box::new(DeriverseDataClientFactory::default()),
    Box::new(data_config),
)?;

let mut node = builder.build()?;
node.run().await;
```

That is the whole integration. From here Deriverse is just another venue to
your strategies.

#### 3. Point it at an RPC endpoint

Every field is optional and defaults to Deriverse mainnet:

| Field | Default | What it is |
|---|---|---|
| `rpc_url` | `https://rpc-mainnet.deriverse.io` | Solana RPC, HTTP — snapshots and reconciliation |
| `ws_url` | `wss://rpc-mainnet.deriverse.io` | Solana RPC, WebSocket — the `accountSubscribe` live feed; in the exec config, the execution client's log subscription |
| `api_key_path` | none | A file holding your RPC provider's API key, for a keyed endpoint |
| `program_id` | mainnet program | The Deriverse on-chain program |
| `program_version` | mainnet version | Override **together with** `program_id` to target devnet |
| `commitment` | `Confirmed` | Solana commitment level; the execution client refuses `Processed` |
| `event_commitment` | `commitment` | Exec config only: the level of the execution client's log subscription, of its first send's preflight and of its account-state read; every other read stays at `commitment`. The execution client refuses one above `commitment`. What an order event then reports: "What the adapter trusts" |
| `http_timeout_secs` | — | HTTP request timeout, in seconds. 0 is refused |
| `reconcile_interval_secs` | — | How often to re-fetch every instrument's snapshot and check it against the live feed, in seconds. 0 is read as 1; a value past the clock's range (about 2^63) is refused |
| `staleness_threshold_slots` | — | A slot heartbeat silent for this many slots, at 600 ms each, flags every subscription's feed degraded. 0 is refused |

An instrument's first quote is a snapshot read when that read finds a book
with both sides and no notification of a newer slot came before its reply;
else the first quote is the socket's. The read
is made when the instrument is subscribed, or at `connect` for one subscribed
while the client was disconnected, and once more at every later `connect`.
After that a quote comes from the socket, which notifies on a change only, or from a snapshot
check that found a top price the last quote did not have at a slot newer than the last the
feed applied: that check is a divergence (`FeedFreshness::reconcile_divergence_count`). A check
that found another top price at a slot not newer is dropped, as a stale socket notification is
(`FeedFreshness::drops_stale_count`), and is no divergence. Both log a `WARN` line with the
check's slot, the feed's last applied slot (read just before the slot test for a divergence,
just after it for a dropped check), and the top bid and ask of the check and of the last quote. The checks compare top prices, not sizes, and never with a quote from before the
last `connect`.

The feed logs an instrument `DEGRADED` (at `ERROR`, and `recovered` at `WARN`)
in two cases:

- the slot heartbeat is silent;
- the socket is not serving the instrument: two snapshot checks found the top
  price moved, and the socket delivered no notification for it since the first
  of them. A notification clears it, and so do the next `connect` and a
  `reset`, which ends the subscription; nothing else does. On a socket that
  recovered while the book is quiet, it stays raised until one of them.

A quiet book, a failed snapshot read and the commitment level do not flag it.
What the flag does not see:

- A subscription the socket has stopped serving is flagged only once its top
  price has moved before two checks. Until then its quotes come from the
  checks: a price is one interval old at most, and a size that changes at an
  unchanged price is not emitted.
- A change that lands between an instrument's first read and the socket's
  confirmation of its subscription reaches the feed at the next check, not
  before.
- An account that no longer decodes logs an `ERROR` for every notification and
  every read, and is not flagged.
- A top of book Nautilus cannot represent (a size below zero, a price or a
  size past its range) logs an `ERROR` where the quote would be emitted, and
  no quote. A check that meets one at prices the last quote did not have, at
  a slot newer than the last the feed applied, counts it as a move the socket
  did not show, and as one read that contradicts the socket. Two of them with
  no notification between log the instrument `DEGRADED`, with the text of a
  socket that is not serving it.

Two limits of the feed itself:

- A check that finds a move ahead of the socket's notification of it stays
  counted until the socket next notifies for that instrument. A second such
  check before then logs `DEGRADED` on a socket that is serving, for one pass
  of the watchdog (2 s).
- A snapshot read and a notification are emitted by separate tasks, and each
  checks the slot and emits in two steps: an older quote can follow a newer
  one, until the next change or check.

`rpc_url` and `ws_url`, here and in the exec config, carry no credential: no
key in the path or query. A keyed provider is authenticated by header: put the
key in a file (one line) and set `api_key_path`, in both configs. The adapter
sends it as `x-api-key` on every HTTP request and websocket handshake to the
`rpc_url` or `ws_url` endpoint you set, and never to a default one, nor to a
send endpoint (`send_rpc_url`, below), which has a key of its own. With
`rpc_url` set and `ws_url` left out, reads and orders (without
`send_rpc_url`) go to your provider with the key, and the feed and
the execution client's log subscription run on Deriverse's endpoint without
it. `api_key_path` with neither URL set is an
error, and so is a key file that holds a wallet keypair. A URL that does hold a
credential is not protected. The HTTP client names an endpoint by its origin
alone (scheme, host, port) in a transport error and writes no URL at `trace`;
the websocket library, at `trace`, logs each handshake request whole, the
URL's path and query included. A value that is not a URL at all
(`rpc_url` takes `http` or `https`, `ws_url` takes `ws` or `wss`, each with a
host) is refused when the client is built, and the error does not repeat it.

Like the wallet key, the API key's value never appears in an error, in `Debug`
output or in a log line this crate writes; only the path does. That holds
unless your provider sends the key back: an error and an `OrderRejected`
reason quote the provider's own text (the first 200 characters of an error
body; the first 16,384 of a JSON-RPC error's message and logs), so a provider
that echoes the key puts it there. One limit sits in the libraries underneath:

- At `trace` level the websocket library logs each handshake request whole,
  the key header included. Keep `tungstenite::handshake::client` at `debug` or
  above in your logger. `drv-probe` does. The HTTP side has no such line:
  measured at `trace` with `drv-probe version`, two keyed reads over HTTP/1.1
  and two over HTTP/2 wrote the key to the log zero times.

A redirect does not carry the key to another origin: the HTTP client refuses
to take a request with a body there, and every call this crate makes has one.
Measured with a redirect to another port: the call fails and the other server
receives nothing. The `https` to `http` case and the limit of ten redirects
are read from the library's source and its own tests, not measured here. On
the `0.68.0` crates, which `v0.1.2` and the tags before it build on, the same
redirect delivered the request and the key.

An endpoint works when it takes no credential in its URL and serves
`accountSubscribe`, `getProgramAccounts` with `memcmp` and `dataSlice` (the
directory read at connect), and transaction history: `getTransaction` and
`getSignatureStatuses` with `searchTransactionHistory` (the confirm and expiry
reads). A node without history answers both with `TransactionHistoryNotAvailable`
(Agave `rpc/src/rpc.rs`, `check_if_transaction_history_enabled`), so an order
whose transaction its send does not refuse reaches a terminal event only by
a log notification that is its outcome (below), and never by expiry. The
execution client also asks for `logsSubscribe` (the logs that mention the
venue program), `getMultipleAccounts` and `getSignaturesForAddress`. The
outcome of the client's own transaction and the fills of its resting orders
are learnt from the log notifications: the transaction's slot, its error and
its log lines. `getTransaction` is read for a notification with no slot,
for one of a transaction that did not fail whose log is cut (`Log
truncated`) or that has no lines, and by the scan; a
transaction of the client's that no notification resolves within
`signature_poll_interval_ms` of its send has its status read then, and
every `signature_poll_interval_ms` after, with its block height for the
expiry proof, and `getTransaction` once its status is `confirmed`. The
status and height reads of a sent transaction begin one interval after its
send, not at it. `getMultipleAccounts` and `getSignaturesForAddress` find a
fill no notification brought; `getMultipleAccounts` also reads the account
state. The log subscription, the first send's preflight and the account
state are at the client's `event_commitment`; every other call that names a
level, the order-state reads, `getTransaction`, the scan and the expiry
proof's reads included, is at its `commitment`. Measured on mainnet on
2026-12-18 over 15 minutes, about 12,400 transactions of the venue program seen on five subscriptions: a
notification's slot was the same on every subscription, and equal to the
slot `getTransaction` returned (24 of 24 sampled); its log lines equalled
`getTransaction`'s (24 of 24); no subscription lost a notification; 0.6% of
the transactions carried the `Log truncated` marker. The default endpoint is
Deriverse's own, and it serves the first four. Against it the client has used `logsSubscribe`,
`getMultipleAccounts` and `getSignaturesForAddress` on mainnet (2026-12-09).
The execution client's
websocket carries that log subscription
and nothing else, so on a program with no transaction for 30 seconds (devnet,
by the `program_id` override) the client takes the socket for dead and
reconnects: one error line each time and a short gap in the notifications,
while the periodic read of the order accounts still finds a fill.

Orders, cancels, mass cancels and replaces go out by `sendTransaction`, to
`rpc_url`'s endpoint, or to `send_rpc_url`'s when the exec config sets it: a
provider with a faster path to the block leaders, say, while every read stays
on `rpc_url`'s endpoint (the blockhash, the statuses, the transactions, the
account and order state) and the log subscription on `ws_url`'s. The send
endpoint's reply is the one a send error is read from.
`send_api_key_path` names the send endpoint's key file; that key goes to
`send_rpc_url`'s endpoint alone, as `x-api-key`, and `api_key_path`'s key
never goes there. `send_api_key_path` without `send_rpc_url` is an error.
`connect` makes no call to the send endpoint, so a wrong `send_rpc_url` or a
wrong key shows at the first send, by what the endpoint answers: a rejected
operation (a 401 or a 403, say), or a `warn` line (`deriverse send transport
failure (HTTP 404: …); outcome unknown` for an HTML page at a mistyped path)
and an operation that ends by the expiry proof unless a status read finds
the transaction.

The first send is preflighted at the client's `event_commitment`: the
endpoint simulates the transaction and refuses one the venue would refuse,
before it passes anything on. The simulation reads the bank of that level:
measured on mainnet on 2026-12-18 on the venue's endpoint, a simulation at
`confirmed` refused a replace sent within 0.15 s of the order's previous
replace 367 times of 384, as not resting. With `skip_preflight` set (off by
default) the first send is `skipPreflight: true` alone: some rate-limited providers charge a simulated
send several times a plain one. What that costs: a transaction the venue refuses
lands, fails and pays its network fee (5,000 lamports and the priority fee),
and the client learns of the refusal at its poll, a confirmation after the
send, not from the send's reply. The operation then takes the event of a
transaction that landed with that error, without the simulation's log lines:
`OrderRejected(DERIVERSE_PROGRAM_ERROR: …)`, `OrderCanceled` for an IOC that
matched nothing, `DERIVERSE_NOT_RESTING` for a cancel or a replace of an order
that no longer rests. A transaction the cluster refuses before it executes
(its fee payer short of the fee, an account that does not load) is recorded
nowhere: sent with `skip_preflight` it never gets a status, and its operation
ends by the expiry proof, a few minutes later, as a transaction that never
landed, where a preflighted send is refused at once with the endpoint's
reason.

While no status read finds a sent transaction, the
client sends it again, to the endpoint of its first send, the same signed
bytes, with `skipPreflight: true` and
`maxRetries: 0`, 2 s or more after its last send, until it reads the block
height past the transaction's `last_valid_block_height`; the reply to such a
resend decides nothing. A send refused at preflight with `Blockhash not
found` is no reject: while that height read has not passed the transaction's
`last_valid_block_height`, the transaction is resent at the next poll; once it
has (the blockhash was expired), nothing is resent, and the expiry proof
cancels the order. A resend is not simulated: a transaction the endpoint would
have refused at preflight, whose first send was answered `Blockhash not found`
or was lost in transport, can land and fail on chain. Its fee is paid, and the
order takes the event of a transaction that landed with that error
(`OrderRejected(DERIVERSE_PROGRAM_ERROR: …)`), without the simulation's log
lines.

```rust
let data_config = DeriverseDataClientConfig {
    rpc_url: Some("https://my-private-rpc.example.com".into()),
    ws_url:  Some("wss://my-private-rpc.example.com".into()),
    api_key_path: Some("/path/to/secrets/rpc-api-key".into()), // omit for a keyless endpoint
    ..Default::default()
};
```

The bundled tools (`drv-probe`, `drv-capture`, `drv-setup`, `drv-spot-order`,
`drv-exec-live`) take the same three settings as flags: `--rpc-url <url>`,
`--ws-url <url>` and `--api-key-file <path>`. Every flag of every tool is
written with a space before its value. A tool refuses the whole command line,
before it connects or writes a file, when it holds `--flag=value`, a flag the
tool does not take, a flag without its value, a flag given twice, or any other
argument after the subcommand. Every tool's first line of output names the
endpoints it resolved, hosts only, and whether the key goes to each:

```
endpoints: rpc my-private-rpc.example.com (api key), ws rpc-mainnet.deriverse.io (no api key)
```

`drv-exec-live` writes the same in the `run` line of its output file.

Rate limits: a read the provider answers with HTTP 429 waits the `Retry-After`
it names (1 s if it names none, 5 s at most) and is sent again, three sends in
all. An order whose send is refused with HTTP 429, 401 or 403 is rejected at
once and not sent again (`Blockhash not found` apart: above): your strategy
decides whether to resubmit. The reason
of that `OrderRejected` is the provider's JSON-RPC message, then each log line
it carries. For a body that is not JSON-RPC it is `HTTP <status>: ` and the
body: whole up to 200 characters, else its first 200 followed by
`… (<size> bytes)`. Control characters in either are escaped. The reject rests
on one assumption:
a provider that answers a send with 401, 403 or 429 did not forward the
transaction. If yours can answer so after forwarding it, a rejected order can
still land.

### Execution

Placing orders needs a funded Solana wallet and an activated Deriverse account.

As the status table above says, this is spot: a LIMIT IOC order, or a MARKET
order with time in force IOC or GTC, submitted through `submit_order(...)` in
a strategy, reaches the venue as an IOC. The `ExecutionClient` registers a
Nautilus **Cash** account — no margin or leverage accounting on the Nautilus
side, matching spot. A LIMIT order with any other time in force but GTC,
post-only on an order that does not rest and reduce-only are not implemented
— a strategy that tries one gets a local `OrderDenied`, with nothing sent to
the venue. The same wallet is also
used directly by the `drv-spot-order` binary and this crate's own transaction
layer, with no Nautilus node involved.

Resting orders are in progress. A LIMIT GTC order is sent to rest, post-only
included: `OrderAccepted` under the venue order id `<instrument id>-<order
id>`, then `OrderUpdated` if the venue placed it at another price than the
one sent (a price off the tick; a post-only price that would have traded).
`cancel_order`, `batch_cancel_orders` and `cancel_all_orders` each send a
cancel transaction for an order of the client's table: one it rested, or one
the wallet had resting when the client connected. A cancel of anything else
is an `OrderCancelDenied`, and one the venue refuses or that expires is an
`OrderCancelRejected`. A fill of the resting order by another trader is an
`OrderFilled` with `liquidity_side = MAKER`, read from that trader's
transaction; where the client could not read the transaction, the node gets
an `OrderStatusReport` of the order in its place and books the fill from it.
When the cancel's own report shows less left of the order than the client
holds, the client holds the cancel back and checks it again every
`signature_poll_interval_ms`, twice at most (1 s at the default): a fill
read meanwhile is the order's `OrderFilled`, followed by `OrderCanceled`.
With no fill by then, that report takes the place of `OrderCanceled`: it is
`CANCELED` and carries the fill.
The client's order status reports state its table, and `connect` reads the
wallet's resting orders from the chain.

`drv-exec-live` has two commands that run this on mainnet. `rest-cancel` rests a
post-only bid of the minimum quantity 5% under the best bid (`--below-bps`,
200 to 800 basis points), checks the client's order status reports and the
venue, connects a new client as a restarted process would, and cancels the
order from it. No fill is intended at that distance, and a fill fails the
run. `rest-touch` rests the same bid at the best bid, waits for a maker fill
(`--wait-secs`, 120 by default) and cancels what is left: it uses funds.
Each order is of the venue's minimum quantity at the price the venue places
it at, a bid's floored to the price step and an ask's raised to it (0.05 at
50 USDC or less, 0.02 above; what was measured: [Replacing a
ladder](#replacing-a-ladder)).
`sell-back` sells what a run bought when it is not under that minimum at the
MARKET bound over the book the command reads before its order; the client
reads the book again when it sends, and a sell under the minimum at the
bound it computes then (the bound fell to 50 USDC or less between the two
reads) is refused by the venue (error 130), nothing filled. A fill under the
minimum stays in the wallet; `rest-touch`'s fact `sell_back` says which. A run that
fails after its order is sent asks for one mass cancel, and its verdict names
every order that still rests with the `drv-spot-order cancel` command that
removes it.

Both ran on Solana mainnet on 2026-12-09 at commit `caea721`, driving the
client directly, 0.02 SOL an order. `rest-cancel`: the order was accepted and
rested, a new client read it back at `connect` and cancelled it, and the
cancel came back as the order's `CANCELED` status report. `rest-touch`: two
bids rested with no fill and were cancelled as `OrderCanceled`; a third was
filled whole by another trader's transaction eleven slots after it was
placed, and the client reported one `OrderFilled`, maker, with the venue's
rebate as a negative commission, 1.97 s after the acceptance. Not run
through the client directly: a partial fill that then rests, a fill the
notification misses, a mass cancel and a cancel that shows less left than the
client held, which ran inside a node (below); a fill of an order found at
`connect`, which has not run on mainnet.

Inside a Nautilus node, the same day at commit `a795311`, the strategy of the
`drv-node` example rested that order twice. `rest-cancel`: the bid was
accepted 0.93 s after its submit and cancelled by the strategy, with its
`OrderCanceled` 0.98 s later. `rest-touch`: a bid at the best bid was filled
for 0.002023291 of its 0.02 by another trader's transaction 17 s after its
acceptance, and the venue removed what was left in that same transaction, a
remainder under its minimum order. The strategy got one `OrderFilled`, maker,
with the rebate, then one `OrderCanceled`, with no cancel sent, and the node's
order ended `CANCELED` with that quantity filled.

The example ran the other shapes later that day. At commit `2a70e1e`, a bid of
0.02 at the best bid was filled whole 5.2 s after its acceptance: one
`OrderFilled`, maker, with the rebate, and the node's order ended `FILLED`. At
commit `9d2eb73`, `rest-mass-cancel`: the strategy's `cancel_all_orders` came
back as the order's `OrderCanceled` 0.93 s after its acceptance. And
`rest-touch --qty 0.06`: a bid was filled for 0.013682098, the 0.046317902
left rested for 1.7 s, and a second transaction filled it: two `OrderFilled`,
maker, and the order `FILLED`. It was the sixteenth bid of 0.06: ten were
filled whole, two partial fills left less than the venue's minimum order,
which the venue removed, and three were not filled.

A fill the client is not notified of was run with `--ws-url` set to a relay
that passes everything but log notifications, so the client had to find the
fill by its order-state read and its scan (`getSignaturesForAddress`). At
commit `2a70e1e` (0.2.1) the fill was lost: a bid was filled whole three slots
after it was placed, the client logged that the order `rests no more and no
report of its leaving was read`, the node's order stayed `ACCEPTED`, and its
cancel was denied. That is the defect 0.2.2 fixes
([CHANGELOG.md](CHANGELOG.md)). At commit `157a283`, a bid was filled for
0.008101458 3.2 s after `connect`, before the client's first order-state
read, and the venue removed what was left: the strategy got one `OrderFilled`,
maker, with its trade id and the rebate, then `OrderCanceled`, 7.6 s after the
notification was withheld. In that run the scan also met another party's
transaction with truncated logs, and logged one error for it.

Solana keeps at most 10,000 bytes of a transaction's logs and writes `Log
truncated` in place of the first line over that cap; aggregator routes that
pass through the venue reach it. The client reads such a transaction's lines
up to that marker and none after it, so a fill whose line stands before the
marker reaches the node as any other. A log notification that holds the
marker is not applied as it is: the client reads the transaction, whose
`getTransaction` reply also counts the venue program's instructions. When one
of them has no invocation that closes before the marker, the client logs one
error naming the cut, and the order-state
reads that follow settle what the cut held: an order filled in part after
the marker is reported with what the read holds of it, and one that the read
and the fills the client applied since leave nothing of is reported
`FILLED`. An order that rests no more at that read, with no line read of
its leaving, is reported `FILLED` when the venue's own count of the client's
filled orders says so: the venue counts each resting order it fills in full,
and the client compares that count with the orders its own fill lines
emptied. It does so when the second read in a row that lacks the order is
settled, two to three `order_state_interval_secs` after the fill (10 to 15 s
at the default). While a replace of an order the read lacks is in flight,
the count decides nothing at that read: an order that leaves there leaves
with no event, and the count is kept for the read after. The count is one
per wallet,
so the client uses it only while the wallet has orders on one instrument.
An order the client's table does not hold (one another program placed on
the same wallet, or one of the client's own that was filled before its
placement was applied), filled in full between the same two reads as an
order that left for another reason, makes the client report that other
order `FILLED`. With orders on two instruments, or when the count does not
say so, the order leaves the table with no event
([#69](https://github.com/cryptomaltese/deriverse-nt-community/issues/69)).
Orders at the best bid and ask met two such swaps, of 135 and 109 log
lines, in about three hours on 2026-12-12; the count's rule has not run on
mainnet yet. Of 1,850 successful transactions
that invoke the venue on instrument 0's account, read on 2026-12-09, 48 had
cut logs, all of them routes; in
47 every venue invocation closed before the marker, in one the cut fell
inside the venue's invocation after its reports, and none had a venue report
after it.

A strategy that quotes both sides, the one [`examples/quoter`](#quoter-example)
is built from, ran inside a node on 2026-12-09 and 2026-12-10: post-only bids and asks of
0.02 WSOL, replaced as the price moved, with single cancels and mass
cancels. On 0.2.2 the run ended after three fills. The third, of an ask,
stood in a route whose logs were cut 81 lines after it, and the client read
no line of that transaction: the node's order stayed `ACCEPTED` and its
cancels were denied. With the client reading up to the cut (the change
merged as `a44e4d5`) it ran 15 minutes: 37 fills, each one `OrderFilled`,
maker, with its trade id and rebate. Three of them stood in transactions
with cut logs, 12 to 54 lines before the marker; all 1,994 successful
transactions on the instrument in the run's window were read and each fill
matched to its line. At commit `a44e4d5` it ran four hours: 3,111 orders,
2,656 cancels, 51 mass cancels and 733 fills, each one `OrderFilled`, maker,
and the fills summed to the change of the venue account's WSOL to the unit.
Two things seen in that run are two more defects 0.3.0 fixes
([CHANGELOG.md](CHANGELOG.md)): 25 of the fills reached the node 6 to 11 s
late, each read before its order's own submit was applied; and once the
client dropped an order that still rested, on an order-state read whose
header was past its order accounts, and took it back at the next read. At
commit `227f4a9` it ran one hour: 765 orders and 154 fills, each one
`OrderFilled`, maker. Five were read before their order's submit was
applied, and each followed its `OrderAccepted` at once. With bids and asks
of 0.15 WSOL at the same commit it ran four hours: 4,797 orders and 1,370
fills, every one maker, and the fills summed to the change of the venue
account's WSOL to the unit; 116 were read before their order's submit was
applied. Nine of the fills reached the node from a cancel's report, not as
the client's `OrderFilled`: a cancel of the order landed just after the fill
and was applied before the fill's notification, it left less than the client
held, and the node booked the difference as the fill, with its quantity and
price, no venue trade id and no rebate
([#48](https://github.com/cryptomaltese/deriverse-nt-community/issues/48)),
which 0.3.0 fixes too.
The endpoint reset the WebSocket three times; the client reconnected in
250 ms each time and the sum above covers those minutes. Two orders'
transactions never landed, and each was `OrderCanceled` 141 s after its
submit. About eight times an hour an `AccountState` held a total off by a
resting order's quantity for one read, another defect 0.3.0 fixes. At
commit `340a19a` it ran one more hour, 799 orders and 173 fills: one
`AccountState` was off that way, its accounts read in one reply that was
not of one moment
([#50](https://github.com/cryptomaltese/deriverse-nt-community/issues/50)).

At commit `bcde7dd`, with a take-off that leaves less than the client holds
made to wait, an unseen transaction sent again, and `BlockhashNotFound` at
preflight left pending, it ran four more hours: 3,747 orders and 826 fills,
every one `OrderFilled`, maker, with its trade id, and the fills summed to
the change of the venue account's WSOL to the unit. Three transactions
would have taken an order off with less left than the client held, two
cancels and one revoke by the venue: each waited, the earlier fill's
transaction was read 0.14 to 0.56 s into the wait, and no fill reached the
node from a report. Seven transactions were not seen 2 s after their send;
each was sent again, once or twice, and all seven landed, 12 to 27 slots
after their blockhash was read. Whether a resend or the endpoint's own
forwarding landed them is not known. No order was refused at preflight,
none waited out its expiry proof, and no `AccountState` was off. The
endpoint reset the WebSocket twice. One fill landed while the socket was
down: no notification named it, and it was `OrderFilled` about 6 s later,
when the next settled order-state read ran the scan; three cancels of the
order were answered `DERIVERSE_NOT_RESTING` meanwhile
([#56](https://github.com/cryptomaltese/deriverse-nt-community/issues/56)).

With its requotes sent as quote replaces (`modify_order` for one side,
`modify_orders` for both; [Replacing quotes](#replacing-quotes)), at commit
`dc372b3` it ran four hours on 2026-12-11: 1,617 orders, 3,888 order moves in
2,959 replace transactions, and 1,454 fills, every one `OrderFilled`, maker,
with its trade id, and the fills summed to the change of the venue account's
WSOL to the unit. 3,469 moves were answered by an `OrderUpdated` at the price
and quantity asked, 0.89 s after the modify at the median and 3.97 s at the
longest; the node timed none out. 248 were refused `DERIVERSE_NOT_RESTING`,
their order filled or cancelled first, and 171 had their order close with the
modify out. Of 929 two-sided replaces, 157 were refused whole because one of
the two orders had just been filled. 18 transactions not seen 2 s after
their send were sent again and all landed. The endpoint reset the WebSocket
three times, and no fill was left to the scan.

[`examples/quoter`](#quoter-example) itself (`drv-quoter` at commit `a05702a`,
its reference price from NautilusTrader's Hyperliquid data client in the same
node) then ran four hours: 737 orders, 2,830 order moves in 2,208 replace
transactions, and 740 fills, every one `OrderFilled`, maker, with its trade
id; the fills summed to the change of the venue account's WSOL to the unit,
and nothing rested after its exit. 2,503 moves were answered at the price and
quantity asked. In 19 the order came back larger than asked, by a fill that
landed after the replace was sent, and in 10 the venue rested a post-only
quote that would have crossed one to three price steps away. The endpoint
reset the WebSocket five times, and no fill was left to the scan.

At release 0.4.0's code (commit `409f371`) it ran one more hour on 2026-12-13:
75 orders, 615 order moves in 414 replace transactions, and 78 fills, every
one `OrderFilled`, maker, with its trade id; the fills summed to the change of
the venue account's WSOL to the unit, and nothing rested after its exit. The
endpoint did not reset the WebSocket and no fill was left to the scan. Every
order-state read of that hour agreed with the table, and at each the venue's
count of the client's filled orders equalled the client's own: no line of a
count ahead was logged. So the hour reported no order `FILLED` by that count;
that report has run in the tests only, not yet on mainnet.

A `getMultipleAccounts` reply of this endpoint is not always of one moment.
An `AccountState` read from such a reply can hold a total off by a resting
order's quantity until the next read
([#50](https://github.com/cryptomaltese/deriverse-nt-community/issues/50)).
Beside that run, one such read every 200 ms for 4.25 hours, 75,582 replies,
held none.

No order-state read was dropped in any of these runs: an order kept past
one read that lacks it has not run on mainnet. Nor has a re-base on a read
of two moments, whose two conditions tests alone show, nor, inside a node,
a fill of an order found at `connect`.

Two gaps are measured inside a Nautilus node and not closed
(`tests/node_resting.rs` pins each):

- An order whose resting entry the client drops with no event (the venue's
  count of the client's filled orders does not say it was filled in full,
  or the wallet has orders on another instrument, and an
  order-state read no longer holds it while the instrument is marked: the
  first read that lacks an entry of an unmarked instrument is dropped and
  marks it, and a read that agrees with the table, or a re-base, unmarks it;
  and no line the client reads says why: the line stands at
  or after a transaction's `Log truncated` marker, or in a transaction the
  scan cannot read or does not reach, or an order-state read of the instrument
  settled past the line before the order's own submit was applied) stays
  `ACCEPTED` in the node, and a cancel of it is denied.
- A node that filters unclaimed external orders
  (`filter_unclaimed_external_orders`) books nothing for an order it does
  not hold: no order, and no fill of it.

A status report carries the fills the client has already sent of its order
as `OrderFilled`, so the node books each fill once whichever of the two it
handles first; a fill whose report the node handles first, as it can while
its clients connect, reaches the strategy flagged `reconciliation = true`.
The client keeps its newest 10,000 fills for this. An older fill is in no
later report, and is counted twice if a report overtakes its `OrderFilled`
while the node's clients connect.

An order's own fill arrives as one or more `OrderFilled` events, read
straight out of your own confirmed transaction's logs. An IOC that matches nothing comes
back as `OrderCanceled` with no venue order id — the venue fails the
instruction itself with its own `NoTradeIOC` error rather than letting an
empty order rest — and a transaction that falls off its blockhash before
confirming resolves the same way, `OrderCanceled`, once the expiry is
proven. The [`execution` module's doc comment](src/execution.rs) has the
exact event sequence for every outcome.

This path was accepted live on Solana mainnet, most recently on 2026-12-01 at
commit `5664093`, twice over. Driving the client directly: an order form it
does not support, denied locally with nothing sent; an IOC sent where nothing
could match, which canceled with no funds moved; a small IOC buy that filled;
and a MARKET sell that closed the position back out. Then through a Nautilus
`LiveNode` at its default configuration: a post-only order denied in
`on_order_denied`, an IOC that could not match canceled, and a crossing IOC
filled. The transactions are listed in [CHANGELOG.md](CHANGELOG.md). Release
0.1.1 repeated the steps that move no funds on 2026-12-02 at commit `9da3325`,
through the client and through a `LiveNode`: the denials, and the IOC that
cannot match. Release 0.1.2 repeated them on 2026-12-04 at commit `8265b7b`. Release 0.1.3
repeated them on 2026-12-06 at commit `934bc92`, on the `0.69.0` crates. Release 0.2.0
repeated them on 2026-12-09 at commit `77d7d89`, and rested and cancelled one order through
the client. Release 0.2.1 repeated them the same day at commit `7af7aed`, and rested and
cancelled one order from a strategy inside a node. Release 0.2.2 repeated them the same day at
commit `5ebd214`, and rested two orders from a strategy, one cancelled by a mass cancel.
Release 0.3.0 repeated them on 2026-12-11 at commit `6a9ca04`, the same way.
Release 0.4.0 repeated them on 2026-12-13 at commit `409f371`, and rested a bid and an ask from a
strategy inside a node, moved both with one `modify_orders` and the ask again with
`modify_order`, and cancelled them.

#### Replacing quotes

`modify_order` and `modify_orders` replace resting orders with the venue's
quote replace: one transaction per command, for up to 12 orders of one
instrument, that lands or fails whole. A two-sided requote is one call:

```rust
self.modify_orders(
    vec![
        (bid_id, None, Some(new_bid_price), None),
        (ask_id, None, Some(new_ask_price), None),
    ],
    None,
    None,
)?;
```

Each order keeps its client order id and moves to a new venue order id: one
`OrderUpdated` per order, under that order's own modify command, at the
price the venue placed the new order at. The node keeps the old venue order
id as an alias of the order. A replace that fails is one
`OrderModifyRejected` per order, and every order keeps its old price and
id: `DERIVERSE_NOT_RESTING` when one of the orders no longer rests (the
whole batch fails, so the strategy re-issues the survivors), the venue's
reason when it refuses the transaction (132: the balance does not cover the
new orders), `DERIVERSE_EXPIRED` when it never lands. A replace that lands
with logs the client cannot read whole (cut by the runtime, or missing)
gives no event to an order whose new order's line it did not read: the
node's in-flight time-out restores that order, and its new venue order
comes back to the node as an external order.

What to know before quoting with it:

- **Every replace is a new venue order**, at an unchanged price and for a
  smaller quantity too: the order joins the back of the queue each time.
- **A fill that races the replace grows the order.** The new order is sized
  when the replace is sent; a fill of the old order that lands first is not
  netted out by the venue, and the order's quantity becomes the quantity you
  asked for plus that fill. The fill reaches the node either way: as the
  order's `OrderFilled`, or as a fill the node infers from the order's status
  report, just before the `OrderUpdated`.
- **One order type per batch.** Post-only orders and plain orders cannot be
  replaced in one `modify_orders`: the batch is denied
  (`DERIVERSE_NO_MODIFY: one order type per replace`).
- **One replace in flight per order.** A modify of an order whose replace is
  not resolved yet is denied with `DERIVERSE_MODIFY_IN_FLIGHT`: wait for its
  `OrderUpdated` or `OrderModifyRejected`, about one confirmation, before
  the next price.
- **Only a resting order can be modified.** A modify before the order's
  `OrderAccepted`, or of an order the client does not hold resting, is
  denied with `DERIVERSE_NOT_RESTING`; a trigger price and a quantity at or
  below what the order has filled are denied too, and so is an order whose
  instrument the venue directory read at `connect` does not hold
  (`DERIVERSE_NO_MODIFY: instrument outside the directory`). Every denial
  is local, sends nothing, and denies the whole batch.
- **The node times a modify out after about 25 s** (its in-flight check, at
  its defaults) with `OrderModifyRejected` naming `INFLIGHT_TIMEOUT`, and
  returns the order to its status. The replace can still land after that,
  until its blockhash expires, and its `OrderUpdated` then still moves the
  order. Treat that rejection as "not known yet", not as "failed".
  `drv-node rest-replace` prints FAIL, and cancels what it rested, when that
  time-out comes before the update.
- **A `cancel_order` sent while the order's replace is not resolved** names
  the old venue order: when the replace lands first, the cancel is
  `OrderCancelRejected(DERIVERSE_NOT_RESTING)` while the order rests under
  its new venue order id. Wait for the `OrderUpdated` before cancelling, or
  use `cancel_all_orders`, which takes the new order.
- **A `modify_orders` whose new bid is at or above its new ask is refused
  whole by the venue** (error 323): every order gets `OrderModifyRejected`.
  At preflight, its reason is the venue's and nothing lands; with
  `skip_preflight`, the transaction lands and fails, its fee paid, and the
  reason is `DERIVERSE_PROGRAM_ERROR: …`.
- **A mass cancel acts on the client's table.** After a replace the client
  could not read whole, the new order is no entry until the next order-state
  read (`order_state_interval_secs`): a `cancel_all_orders` in between sends
  nothing for it and logs a warning
  ([#66](https://github.com/cryptomaltese/deriverse-nt-community/issues/66)).
  No replace of the mainnet runs was read that way.

#### Replacing a ladder

`submit_order_list` with the parameter `deriverse_mass_replace` set to `true`
replaces every order the wallet has resting on one instrument by a list of up
to 32 post-only orders, in one transaction: the venue's mass replace
(instruction 88, with the flag that takes every order off first). It takes off
every order of the wallet on the instrument, on both sides, orders the node did
not place included, then places the list. A ladder is one call:

```rust
// LIMIT orders, time in force GTC, post-only, on one instrument.
let params = serde_json::from_value(serde_json::json!({"deriverse_mass_replace": true}))?;
self.submit_order_list(orders, None, None, Some(params))?;
```

Each order gets `OrderSubmitted`, in list order. When the transaction lands,
each order of the node that it took off gets `OrderCanceled`, and an order the
node does not know gets no event and the client logs an error; then each order
of the list gets `OrderAccepted` under its own venue order id, bids first, each
side in list order: the venue places the bids before the asks whatever the
list's order, and the client names each new order by its side and its rank on
that side. Without the parameter, or with it set to anything but JSON `true`,
every order of a list is denied `UNSUPPORTED_ORDER_LIST: one order per
transaction`, as before.

A list is denied locally, every order with one `OrderDenied` and nothing sent,
for the first of these it meets:

- the client is not connected: `SUBMIT_FAILED: not connected`;
- orders on two instruments, or more than 32 orders:
  `UNSUPPORTED_ORDER_LIST: orders on two instruments`, `…: more than 32 orders`;
- an order `submit_order` would deny (reduce-only, an instrument outside the
  directory, …), an order that is not a post-only GTC LIMIT order, or a
  contingent order (OTO, OCO, OUO, or one with a parent): that order gets its
  own reason (`…: not a post-only GTC limit order` and `…: contingent order` for
  the last two), every other order `…: another order was denied`;
- prices or quantities the instruction cannot carry: it sends every price, and
  every quantity, as a 32-bit multiple of one tick for the whole list, the
  greatest common divisor of the list's prices, and of its quantities, so a
  price of 54.875 beside one of 54.875000001 is refused: `…: a price or a
  quantity the ticks cannot carry`;
- an order, a replace or a list on the instrument whose transaction is not
  resolved yet: `…: a placement open on the instrument`;
- more than 32 orders of the client resting on the instrument: `…: more than 32
  orders resting`.

A list the venue refuses at preflight is one `OrderRejected` per order, with the
venue's reason, and the orders it was to take off stay: 132 when the free
balance does not cover the new orders (the orders taken off are freed first),
323 when a bid is at or above an ask, 130 when an order is under the venue's
minimum quantity at its price (on WSOL/USDC, 0.02 at a price above 50 USDC
and 0.05 at 50 or less, measured on 2026-12-16 around 50 USDC, at 49.900,
50.000 and 50.005, and not measured at 20 USDC or less or above 100; the
client checks neither).
With `skip_preflight` such a list lands and fails, its
network fee paid, and the reason is `DERIVERSE_PROGRAM_ERROR: …`. A list that
never lands is one `OrderCanceled` per order, with no venue order id, once its
expiry is proven; nothing is sent again and the old orders stay: send a new
list. A list that lands with logs the client cannot read whole (cut by the
runtime, or missing) gives `OrderAccepted` to the orders whose line it read and
no event to the others, and the client logs an error; the next order-state read
reports what rests, and an order whose line was not read comes back to the node
as an external order. The instrument is then free for the next list.

What to know before quoting with it:

- **It takes off every order of the wallet on the instrument**, on both sides,
  orders the node did not place included (another process's on the same
  wallet, one found at `connect`). A list keeps no order: the ladder is
  replaced whole. An order the node does not know, such as one another
  process placed on the wallet after the client's last order-state read,
  goes with no event, and the client logs an error.
- **One list at a time per instrument.** A list sent while an order, a replace
  or another list on the instrument is not resolved is denied (`…: a placement
  open on the instrument`): wait for the previous list's `OrderAccepted`s, or
  its rejection, before the next one.
- **A list does not hold back a single order or a modify.** A `submit_order`,
  `modify_order` or `modify_orders` sent in the same instant as a list is not
  denied by it, and may land before the list, which then takes its order off,
  or after it, and rest beside the list.
- **A cancel can race the list.** A `cancel_order` of an order the list takes
  off, sent before the list is resolved, gets `OrderCancelRejected` as well as
  the order's `OrderCanceled` when the list lands first.
- **Prices are sent as given.** The venue's price step changes with the price
  (on `WSOL-USDC.DERIVERSE`: 0.002 USDC above 20 and up to 50, 0.005 above 50
  and up to 100, 0.01 above 100 and up to 200). The client sends each price as
  it is given; the venue moves a price that is off its step (a bid down to it,
  an ask up to it), or a post-only price that would trade, and the order's
  `OrderUpdated`, after its `OrderAccepted`, carries the price it rests at.
- **A fill can race the list.** A fill of an old order that lands just before
  the list reaches the node as the order's `OrderFilled`, before its
  `OrderCanceled`, or, when the client has not read the fill by then, as the
  order's `CANCELED` status report carrying the fill, which the node books (the
  wait described under [Execution](#execution)).
- **The node's risk engine checks the list against the free balance**, which
  excludes what the orders the list takes off hold, although the venue frees
  them before it places the list. A second list larger than what the first
  left free is denied by the node (`CUMULATIVE_NOTIONAL_EXCEEDS_FREE_BALANCE`
  or `NOTIONAL_EXCEEDS_FREE_BALANCE`), with nothing sent. Either turn the
  node's checks off (`bypass` in its `LiveRiskEngineConfig`, which turns off
  every pre-trade check of the node), or size each list to at most half of
  each balance.

[`drv-quoter draw`](examples/quoter/README.md) draws such a ladder, and
`drv-node rest-ladder` ([Operator tools](#operator-tools)) runs two of them
through a node.

#### 4. Set up your wallet

Deriverse is non-custodial, so "your account" is a Solana keypair you control
plus some on-chain accounts derived from it. The `drv-setup` binary walks
through it:

```sh
# 1. Create a hot wallet. Prints the public key only — the secret never leaves
#    the file it is written to.
cargo run --bin drv-setup -- keygen --keypair ~/.config/deriverse/hot.json

# 2. Fund that address with SOL and USDC, then check what the venue sees.
#    You need at least 0.02 SOL: Solana charges account rent, which is held
#    rather than spent — it comes back if the account is closed. Transaction
#    fees come out of the same balance.
cargo run --bin drv-setup -- check --keypair ~/.config/deriverse/hot.json

# 3. One-time: create your Deriverse client accounts and make a first deposit.
#    Both happen in a single instruction. init-deposit takes at most 11 USDC
#    (0 < usdc <= 11, the mainnet dust budget) and refuses more before it
#    loads the key.
cargo run --bin drv-setup -- init-deposit \
    --keypair ~/.config/deriverse/hot.json --usdc 10
```

Step 3 is not optional bookkeeping — on Deriverse your account *becomes* active
when that first deposit confirms on-chain, which is what the
[onboarding guide](https://deriverse.gitbook.io/deriverse-v1/onboarding-and-account-activation)
describes doing through the web UI. `drv-setup init-deposit` is the same thing
without the browser.

The keypair file is the standard Solana format — a JSON array of 64 bytes, the
same thing `solana-keygen` produces, so an existing wallet works. Point the exec
config at it:

```rust
use deriverse_nt::config::DeriverseExecClientConfig;

let exec_config = DeriverseExecClientConfig {
    // Absolute: the loader does no `~` expansion.
    keypair_path: Some("/home/you/.config/deriverse/hot.json".into()),
    market_slippage_bps: 50,
    ..Default::default()
};
```

Key material is never written to logs or error messages — only the public key
and the file path ever appear. Treat the file as a secret: a hot wallet holds
real funds, so fund it with what you are willing to have exposed.

Other exec-config fields: `send_rpc_url`, `send_api_key_path` and
`skip_preflight` (where transactions are sent, and whether their first send
is simulated: "Point it at an RPC endpoint" above), `priority_fee_microlamports` and
`compute_unit_limit` (Solana fee/compute budget),
`signature_poll_interval_ms` (how long after its send a transaction no log
notification has resolved has its status read, and how often after that; a
notification of it ends that wait at once: one that has a slot and is not
cut or empty, or has an error, is the outcome, and any other is read with up
to four `getTransaction` reads 20 ms apart before the status read; how often
a hinted transaction whose notification is not applied as it is is read
again after its first four reads, 20 ms apart; and
how often a cancel that left less than the client held is checked again),
`blockhash_refresh_ms` (0 by default: each transaction is signed against a
`getLatestBlockhash` read made for it, one round trip before its send. From
100 to 2,500, the client reads the blockhash while connected, each read that
many milliseconds after the one before it ended, and
signs a transaction against the latest read while it is younger than 5 s, by
the monotonic clock and by the wall clock, with no read of its own; when that
read is older, or there is none, or the wall clock reads earlier than when
the read was asked for, the transaction gets a read of its own, which becomes
the latest. A host paused for longer than a blockhash's life whose clocks do
not show the pause can sign the transactions it sends after the pause,
until the next refresh is answered, against an expired blockhash; each is
answered `BlockhashNotFound` (with `skip_preflight`, accepted and never
landed) and ends by the expiry proof. A transaction the
ledger would refuse when signed
against the latest read (one identical to a transaction the ledger holds, or
on a blockhash the ledger knows to be expired) also gets a read of its own;
when that read returns the same blockhash the ledger refuses it before any
send (`DERIVERSE_SUBMIT_ERROR: …`). The first of a run of failed refreshes is
logged at `warn`. No client is built at 1 to 99 or above 2,500),
`order_state_interval_secs` (how often the wallet's resting orders are read
from the instrument's order accounts, 5 by default and 1 at the least: it sets
both the HTTP calls a resting order costs, one `getMultipleAccounts` per
instrument each time, and how late a fill can reach the node when no log
notification named it, two of these intervals, or three when the first read
after the fill is dropped: a read that lacks any entry the table holds, after
its scan, is dropped when its instrument is not marked),
`market_slippage_bps` (there is no native MARKET order on Deriverse — every
MARKET order is actually sent as an IOC limit order, priced at a bound away
from the top of book; this field sets how far, in basis points from 0 to
9,999: at 10,000 a sell's bound would be zero, so no client is built with
that or more), `memo_tag` (off by default; when set, every transaction carries
one SPL Memo instruction whose text is `drv-nt/<crate version>`: it names the
software that built the transaction and nothing else), and `leverage` (1–100,
or `None` for the venue maximum).

The priority fee asked on every transaction is `priority_fee_microlamports` ×
`compute_unit_limit` / 10^6 lamports, on top of the base fee, and it is charged
on the limit, not on the units the transaction uses. At the defaults (1,000 and
400,000) that is 400 lamports: each of the three transactions the changelog
lists for 0.1.0 paid 5,400 lamports, 5,000 of base fee and 400 of priority fee,
and used about 24,200 units. A `priority_fee_microlamports` of 10^9 would be
0.4 SOL a transaction. The adapter caps neither field.

**Node config.** This client never gives up on an order in flight: it polls
until the transaction confirms or its expiry is proven, and it keeps polling
through RPC failures. Expiry is proven in the chain's own units, not on a
clock: the block height passes the transaction's `last_valid_block_height`
(about 150 blocks after its blockhash), and then a ledger-backed status read
from a node 512 slots or more past the slot at which that height was read,
far enough that every block the transaction could have landed in is rooted,
still finds no transaction. That is a few minutes at mainnet slot times.

Your node's `LiveExecutionEngineConfig` has its own in-flight check
(`inflight_check_threshold_ms × inflight_check_retries`, about half a minute
by default), far shorter than that proof. It needs no sizing, and it needs
the node's `submission_recovery_policy` left at `RetainUnresolved`, its
default from `0.69.0`, under which the node keeps an unacknowledged order
until the venue has answered for it. The factory says so to the node
(`requires_order_retention_on_command_timeout`): a node configured
`ResolveLocally` does not build with this client. When the check runs out, the node
logs `Submission recovery exhausted` once and leaves the order in flight;
the confirmation or the expiry proof then closes it. Two things follow. A
node you stop while an order is still unresolved says so: `run()` returns
`Submission recovery incomplete at shutdown`, naming the order. And an order
still in flight when the process dies is not followed up by the next one: the
record of what was sent lives in the process. With a cache database the order
comes back `SUBMITTED` and stays so; without one the new node does not know
it at all. Either way, settle it by hand against the chain.

The client reports no positions, and tells the node that too
(`provides_bulk_position_coverage` is `false`): a spot holding is a balance
on the venue, not a position, so the node's position check leaves the
position your fills built alone instead of closing it against an empty
report.

## Using Deriverse from a Nautilus strategy

If you are new to Nautilus: you do not call the adapter. You write a strategy
that implements the `DataActor` trait, the node delivers data to it through
callbacks, and you ask for the data you want by subscribing when the strategy
starts.

**What this adapter supports:** quote ticks, for every instrument you
subscribe.

```rust
use nautilus_common::actor::DataActor;
use nautilus_model::data::QuoteTick;

impl DataActor for MyStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        Strategy::on_start(self)?;
        // (instrument, client id, params) — name the client so the
        // subscription is routed to Deriverse rather than another venue.
        self.subscribe_quotes(self.instrument_id, Some(self.client_id), None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        let (bid, ask) = (quote.bid_price, quote.ask_price);
        // your logic here
        Ok(())
    }
}
```

A `QuoteTick` here is the top of the Deriverse spot ladder — best bid and best
ask with their sizes (`bid_price`, `ask_price`, `bid_size`, `ask_size`). A
one-sided book emits nothing, because a Nautilus `QuoteTick` requires both
sides.

**What is not implemented**, so you know not to reach for it: trade ticks, order
book deltas or snapshots, bars, and instrument discovery. Subscribing to those
will not produce data. Positions are not corrected against the venue: the
node's position is what your fills through this node built, and a holding
bought, sold or moved outside it does not show. Order submission through Nautilus is covered in
[Execution](#execution) above; this example only implements
`DataActor`, so it has no `submit_order` to call. `examples/node.rs` is a
complete strategy that submits one order inside a node; `drv-exec-live`, in
this crate's `bin/`, submits one through the `ExecutionClient` outside of a
strategy.

The node handles `connect` / `disconnect` / `start` / `stop` / `reset` for you
as part of its lifecycle; you do not call them yourself.

## Quoter example

[`examples/quoter`](examples/quoter/README.md) is a two-sided post-only quoter
on `WSOL-USDC.DERIVERSE`, built on this crate: a second package of this
repository's Cargo workspace (`deriverse-quoter`, binary `drv-quoter`). It runs
in one `LiveNode` with the Deriverse data and execution clients and
NautilusTrader's own Hyperliquid data client, whose `SOL-USD-PERP` quotes are
its reference price; fair value is that reference plus an average of the
Deriverse mid's distance from it. It quotes a bid and an ask around fair value,
skewed by its SOL holding inside a band, and requotes a resting order with
`modify_order` / `modify_orders` (the venue's quote replace; `requote_by =
"cancel"` cancels and resubmits instead). It pauses on a fast reference move,
on a fair value far from the venue's mid and on a stale feed, stops on its loss
limits, and exits with a mass cancel. It logs every order event, fill and
markout of a run. Its README is its spec.

```sh
cargo build --release --locked -p deriverse-quoter
target/release/drv-quoter dry-run --config examples/quoter/config/example.toml
```

`dry-run` sends nothing; `run --keypair <path>` trades, with the dust sizes of
the example config. Depending on `deriverse-nt` does not bring the Hyperliquid
client in: it is the quoter's dependency alone, with its default
`high-precision` feature off.

Two seams take other inputs without a change to the quoter: a `Reference`
(where the reference price comes from) and a `QuoteGate` (consulted before
quotes are placed; it can withhold a side, never move one). A binary of your
own depends on the library `deriverse_quoter` and calls its `run_cli` with
them.

[`tools/soak`](tools/soak/README.md) runs the quoter on mainnet with dust and
reads the result: whether every fill reached the node once, as maker, and
whether the fills add up to the venue account's balance.

Measured on mainnet, in basis points of the volume traded:

- the run these figures come from: 2026-12-11, 4.0 hours of quoting,
  `requote_by = "replace"`, orders of 0.15 SOL around a holding of 0.75 SOL,
  740 fills, every one as maker
- profit and loss, total: −1.79
- spread at fill: +1.20
- markout: −1.28
- commission and rebates: +0.11 (maker rebates)
- network fees: −1.83

## Operator tools

Five binaries and two examples ship with the crate. The first three are read-only
and safe to run against mainnet at any time:

| Binary | What it does |
|---|---|
| `drv-probe version` | RPC sanity check — prints the current slot and block height |
| `drv-probe account --instr 0` | Fetches and decodes an instrument, prints top of book |
| `drv-probe soak --minutes N` | Runs the real data client for N minutes and verifies quote monotonicity and reconciliation |
| `drv-capture` | Saves an instrument account snapshot into `tests/fixtures/` |
| `drv-mass-replace-tx` (example) | Prints the unsigned transactions of nine mass replaces (instruction 88, 1 to 32 quotes, and two in one transaction) as the execution client builds them on WSOL/USDC for the wallet `--wallet <public key>`, one JSON line each, for an unsigned simulation (`simulateTransaction` with `sigVerify` false). It takes no keypair and sends nothing: it reads the venue directory, the instrument's lookup table, its best bid and ask, and a blockhash |
| `drv-setup` | Wallet onboarding — `keygen`, `check`, `init-deposit` (**sends transactions**) |
| `drv-spot-order` | Attended spot order `place` / `cancel` / `replace`, bypassing Nautilus; each takes `--side bid\|ask`, since the venue's cancel names the side. `replace` sends the venue's quote replace (instruction 34) of one resting order, `--old <id> --side --price --qty`, or of two with `--old2 --side2 --price2 --qty2`; `--post-only` sends order type 3. It prints the outcome, the compute units and the transaction's report lines. The `ExecutionClient` sends the same instruction for `modify_order` and `modify_orders` (**sends transactions**) |
| `drv-exec-live` | Attended harness that submits a spot IOC order through the `ExecutionClient` itself — the worked reference for driving it outside a strategy. Its orders are of the venue's minimum quantity at their price (0.05 at 50 USDC or less, 0.02 above; what was measured: [Replacing a ladder](#replacing-a-ladder)). Its `rest-cancel` and `rest-touch` commands rest an order and cancel it, and `sell-back --qty q` (0.02 to 0.08, refused under the minimum at its MARKET bound over the book it reads before the order, which the client computes again when it sends: [Execution](#execution)) sells as taker what a run bought (**sends transactions**) |
| `drv-node` (example) | One `LiveNode` at its default config with both clients and a strategy that sends one order (two for `rest-replace`, lists for `rest-ladder`) on the first quote — the worked reference for running the adapter in a node. Each order but a ladder's is of the venue's minimum quantity at its price (0.05 at 50 USDC or less, 0.02 above; what was measured: [Replacing a ladder](#replacing-a-ladder)). Its `rest-cancel` and `rest-touch` commands rest the order from the strategy and cancel it, as `drv-exec-live`'s do through the client; `rest-touch --qty q` rests 0.02 to 0.06, refused under the minimum at the order's price, and `rest-mass-cancel` cancels the order with one mass cancel. `rest-replace` rests a bid and an ask, replaces both with one `modify_orders`, then the ask alone with `modify_order`, and cancels them, printing each event. `rest-ladder --ladder-a <file> --ladder-b <file>` rests ladder A with one `submit_order_list` sent as a mass replace, replaces it with ladder B the same way, sends a list of one bid under the venue's minimum, which the venue refuses, and cancels ladder B with `cancel_all_orders`, printing each event and, after each step, the node's open orders and a direct read of what the wallet has resting (**sends transactions**) |

```sh
cargo run --bin drv-probe -- version
cargo run --bin drv-probe -- account --instr 0
cargo run --example drv-mass-replace-tx -- --wallet <public key>
cargo run --example drv-node -- post-only --keypair <path>
cargo run --example drv-node -- rest-cancel --keypair <path> [--below-bps <b>]
cargo run --example drv-node -- rest-mass-cancel --keypair <path> [--below-bps <b>]
cargo run --example drv-node -- rest-touch --keypair <path> [--wait-secs <s>] [--qty <q>]
cargo run --example drv-node -- rest-replace --keypair <path> [--below-bps <b>]
cargo run --example drv-node -- rest-ladder --keypair <path> --ladder-a <file> --ladder-b <file>
```

`rest-mass-cancel`'s mass cancel takes every order the wallet has resting on
the instrument, not only the one the run placed. Like `rest-cancel` and
`rest-touch`, it refuses to start, sending nothing, when the node already
holds an open order on the instrument.

`rest-ladder`'s lists take every order the wallet has resting on the
instrument off too. A ladder file holds one quote per line, `bid|ask <price>
<qty>`, as `drv-quoter draw` prints it; lines starting with `#` are skipped.
The command refuses to start, sending nothing, when the node holds an open
order on the instrument or a direct read of the venue shows one of the
wallet's there, and when a ladder holds no quote or more than 32, a quote
under the venue's minimum quantity at its price or over one and a half times
it, a price that is not on the venue's price step at that price, a quote less than 200 bps behind the best price of its side, or a
bid at or above an ask. It checks ladder B against the book again before
sending it. After each step it reads the venue, up to three times 2 s apart,
until the read holds what the step leaves: after the two lists, the node's
open orders and no other, each under the venue order id the node holds it by;
after the refused list, the read before it; after the cancel, no order.
Otherwise it cleans up, sends no further step, and fails.

## Build and test

```sh
cargo build --locked
cargo test --locked
```

Rust 1.100.0 minimum. `Cargo.lock` is committed: `--locked` builds the
dependency versions CI tests. The repository is a Cargo workspace: those two
commands build and test this crate; `--workspace` adds `examples/quoter`, which
builds NautilusTrader's Hyperliquid client, as CI does:

```sh
cargo test --locked --workspace
```

The test suite is hermetic and needs no network or
credentials — the two live probes are `#[ignore]`d and run only on request:

```sh
cargo test --test live_probe -- --ignored --nocapture
```

Transaction encoding is locked down by golden fixtures under `tests/fixtures/`,
generated from the venue's own TypeScript kit. Regenerating them against a newer
kit and getting a byte-identical result is how we confirm the adapter still
matches the venue.

The design spec is [`spec/deriverse-adapter.md`](spec/deriverse-adapter.md):
"spec §…" in the code's comments points into it. The spec of a release is
the file at its tag. Why the expiry proof
holds is in [`spec/expiry-proof.md`](spec/expiry-proof.md).

## Contributing

Issues and pull requests are welcome on this repository: see
[CONTRIBUTING.md](CONTRIBUTING.md). To report a vulnerability, see
[SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
