# Deriverse adapter for NautilusTrader

This is a venue adapter that lets [NautilusTrader](https://nautilustrader.io)
trade on [Deriverse](https://deriverse.io).

> This is an independent community project. It is not affiliated with, endorsed
> by, or supported by Nautech Systems Pty Ltd or the official NautilusTrader
> project.

If you already run a Nautilus trading system and you want it to see Deriverse
market data, this crate is the piece that connects the two. You add it to your
node, point it at a Solana RPC endpoint, and your strategies start receiving
Deriverse quotes like they would from any other venue. The default endpoint is
Deriverse's own and needs no key; [a free Carbium key](#running-on-carbium)
works too.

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

- **Price band.** Limit orders must be priced within about 9.375% of the last
  trade price. Outside that, the venue rejects with `InvalidPrice` (131), and
  one such order refuses a whole list. An order that rests and ends up outside
  the band after a trade is taken off by the next new order on its side, from
  anyone: you receive an `OrderCanceled`.
- **Minimum order.** On WSOL/USDC, 0.05 SOL at a price of 50 USDC or less and
  0.02 SOL above it. A smaller order is rejected with `InvalidQuantity` (130).
- **Price steps.** On WSOL/USDC, 0.002 USDC from 20 to 50 and 0.005 from 50 to
  100. The venue moves a price that is off its step: a bid down, an ask up.
- **No size clamping.** Selling more than your available balance is rejected
  with `InsufficientFunds` (132). The venue does not reduce the order to fit.
- **Self-trade prevention.** The venue rejects an order that would match your
  own resting orders with `CrossOrder` (138). Two strategies on one wallet can
  reject each other.
- **The taker fee scales with volatility.** On WSOL/USDC it is `spot_fee_rate` ×
  0.0005 × `day_volatility` of the trade's value: 0.66 bps when measured on
  2026-11-30. Makers receive a rebate. Other instruments can have a fixed fee or
  none.
- **Dust fills.** The last few raw units of an order can fill at a price outside
  its limit. The value involved is negligible, but your strategy will see it.
- **Anyone can list an instrument.** Check the mint before you trade one. The
  adapter names WSOL, USDC, USDT and cbBTC; any other token is `MINT` plus the
  first four characters of its mint. Instruments that end up with the same
  symbol are left out, with a warning.
- **Spot only, for now.** Perpetuals are not live on the venue yet.
- **Finality is a Solana concern.** An order is not live until its transaction
  confirms, and each transaction pays a network fee.

## What the adapter does today

Because Deriverse has no gateway, this adapter speaks Solana directly:

| Concern | How it works |
|---|---|
| Market data | Solana RPC `accountSubscribe` on the instrument account |
| Orders | Signed v0 Solana transactions, built and signed locally |
| Fills | Decoded from transaction logs, streamed by `logsSubscribe` |
| Byte layouts | Taken from the venue's own [`drv-models`](https://github.com/deriverse/drv-smart-contract-common) crate |

| Surface | Status |
|---|---|
| Quotes: best bid and ask, with sizes | Runs on mainnet |
| Instruments, loaded when the client connects | Runs on mainnet |
| Spot IOC and MARKET orders | Runs on mainnet |
| Resting post-only orders (GTC), cancel, mass cancel | Runs on mainnet |
| Moving resting orders (`modify_order`, `modify_orders`) | Runs on mainnet with one or two orders a call; the limit of 12 is untested there |
| Replacing a whole ladder in one transaction, up to 32 orders | Runs on mainnet |
| FOK, DAY and GTD orders, reduce-only | Not supported: denied locally, nothing sent |
| Trade ticks, order book, bars, positions | Not implemented |
| `unsubscribe_quotes` | Not implemented: a subscription lasts until the client is reset |
| Perpetual futures | Waiting for the venue to launch them |
| Python bindings | Not started |

## Reading quotes

This needs no wallet and no API key.

**1. Add the crate.** It needs Rust 1.100.0 or newer, and your project must use
the same Nautilus crates, `0.69.0`.

```toml
[dependencies]
deriverse-nt = { git = "https://github.com/cryptomaltese/deriverse-nt-community", tag = "v0.5.0" }
```

**2. Register the data client.**

```rust
use deriverse_nt::config::DeriverseDataClientConfig;
use deriverse_nt::factories::DeriverseDataClientFactory;
use nautilus_common::enums::Environment;
use nautilus_live::node::LiveNode;
use nautilus_model::identifiers::TraderId;

let mut node = LiveNode::builder(TraderId::from("MY-TRADER-001"), Environment::Live)?
    .with_name("my-deriverse-node".to_string())
    .add_data_client(
        None,
        Box::new(DeriverseDataClientFactory),
        Box::new(DeriverseDataClientConfig::default()), // mainnet
    )?
    .build()?;
node.add_strategy(my_strategy)?;
node.run().await?;
```

**3. Subscribe from your strategy.**

```rust
impl DataActor for MyStrategy {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_quotes(InstrumentId::from("WSOL-USDC.DERIVERSE"), None, None);
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        println!("{} / {}", quote.bid_price, quote.ask_price);
        Ok(())
    }
}
```

A quote arrives each time the instrument's account changes, so two in a row can be
the same. A one-sided book sends none. The client also re-reads the book every 30
seconds to check the stream, and logs `DEGRADED` when the stream has stopped. [`examples/node.rs`](examples/node.rs)
is a complete node with strategies.

### Data client settings

| Field | Default | What it does |
|---|---|---|
| `rpc_url` | `https://rpc-mainnet.deriverse.io` | HTTP endpoint |
| `ws_url` | `wss://rpc-mainnet.deriverse.io` | WebSocket endpoint |
| `api_key_path` | none | File holding your RPC provider's key |
| `commitment` | `Confirmed` | Solana commitment level of the quotes |
| `http_timeout_secs` | 15 | HTTP request timeout |
| `reconcile_interval_secs` | 30 | How often the book is re-read to check the stream |
| `staleness_threshold_slots` | 50 | Slots of silence, at 600 ms each, before the feed is `DEGRADED` |
| `program_id`, `program_version` | mainnet | For devnet, set both, and point the two URLs at devnet |

## Choosing an RPC endpoint

The default is Deriverse's own endpoint. To use another, set `rpc_url` and
`ws_url`, in the data client's config and the execution client's:

```rust
let data_config = DeriverseDataClientConfig {
    rpc_url: Some("https://rpc.example.com".into()),
    ws_url: Some("wss://rpc.example.com".into()),
    api_key_path: Some("/path/to/rpc-api-key".into()),
    ..Default::default()
};
```

- **It must serve** `getProgramAccounts`, `getMultipleAccounts`,
  `getAccountInfo`, `accountSubscribe` and `slotSubscribe`; to trade, also `logsSubscribe`,
  `getSignaturesForAddress` and transaction history.
- **The key goes in a file**, on one line. It is sent as an `x-api-key` header,
  and only to the URLs you set. Do not put a key in a URL: it can end up in your
  logs. Neither should you log `tungstenite` at `trace`, which prints the header.
- **On HTTP 429**, a read is tried three times in all. An order is rejected and
  not sent again: your strategy decides.

### Running on Carbium

[Carbium](https://carbium.sh) is a Solana RPC provider that serves Deriverse's
accounts. A free key runs a whole node.

1. [Sign in](https://carbium.sh/login). Your first sign-in creates a key with
   500,000 free credits, given once. On the KEYS page, press ENDPOINTS, then REVEAL.
2. Save the key to a file. In bash, this asks for it without showing it:

   ```sh
   (umask 077; read -rsp "Carbium key: " K && printf '%s' "$K" > ~/carbium-key)
   ```
3. From a clone of this repository, watch the live book for three minutes. It
   ends with `SOAK PASS`:

   ```sh
   cargo run --bin drv-probe -- soak --minutes 3 \
     --rpc-url https://services.carbium.sh \
     --ws-url wss://services.carbium.sh \
     --api-key-file ~/carbium-key
   ```

In your node, set `rpc_url`, `ws_url` and `api_key_path` to the same three
values in both clients, and give both the same `commitment`. They then share one
scan of the program's accounts; Carbium refuses a second one so soon after the
first. The free plan is for trying things out. By its limits of 2026-12-26 it
covers:

- **about a month of WSOL/USDC quotes** in all, around the clock;
- **about four transactions a minute**, and few account reads. Set the execution
  client's `order_state_interval_secs` to 30 or more: at the default of 5, its
  reads pass the limit within minutes (`HTTP 429`);
- **two starts, then one about every four minutes.**

Carbium does not operate, sponsor or endorse this adapter.

## Trading

### Set up your wallet

Your account is a Solana keypair you control, plus on-chain accounts created by
your first deposit. From a clone of this repository:

```sh
# Create a hot wallet. Prints the public key only.
cargo run --bin drv-setup -- keygen --keypair ~/.config/deriverse/hot.json

# Send it USDC and at least 0.02 SOL (account rent and fees), then check it.
cargo run --bin drv-setup -- check --keypair ~/.config/deriverse/hot.json

# Create your Deriverse account with a first deposit. At most 11 USDC a run.
cargo run --bin drv-setup -- init-deposit --keypair ~/.config/deriverse/hot.json --usdc 10
```

An existing `solana-keygen` file works too. The key is never logged. Keep in the
wallet only what you can afford to expose: every strategy in the node can trade
with it.

### Register the execution client

```rust
use deriverse_nt::config::DeriverseExecClientConfig;
use deriverse_nt::factories::DeriverseExecutionClientFactory;
use nautilus_model::identifiers::AccountId;

let exec_config = DeriverseExecClientConfig {
    keypair_path: Some("/home/you/.config/deriverse/hot.json".into()), // absolute path
    ..Default::default()
};

// On the node builder, after add_data_client:
.add_exec_client(
    None,
    Box::new(DeriverseExecutionClientFactory::new(AccountId::from("DERIVERSE-001"))),
    Box::new(exec_config),
)?
```

Leave the node's `submission_recovery_policy` at its default,
`RetainUnresolved`: the node does not build otherwise.

### Orders

| You submit | What happens |
|---|---|
| LIMIT, IOC | Fills what it can at once; the rest is cancelled |
| MARKET, IOC or GTC | Sent as an IOC limit order, priced `market_slippage_bps` past the top of the book |
| LIMIT, GTC, post-only | Rests on the book |
| LIMIT, GTC | Fills what it can at once; the rest stays on the book |
| Anything else | `OrderDenied`, nothing sent |

Cancel with `cancel_order`, `cancel_orders` or `cancel_all_orders`. Events that
differ from other venues:

- **`OrderCanceled` with no venue order id**: an IOC found nothing to match, or
  the transaction never landed. The second takes a few minutes to prove.
- **`OrderUpdated` right after `OrderAccepted`**: the venue moved your price, to
  its step or to keep a post-only order from trading.
- **`OrderFilled` with a negative commission**: a maker rebate.

The [`execution` module's documentation](src/execution.rs) maps every outcome to
its events.

### Replacing quotes

`modify_order` moves one resting order and `modify_orders` up to 12 on one
instrument, in one transaction that lands or fails whole:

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

Each order gets an `OrderUpdated` and keeps its client order id.

- **You lose queue position**, even at an unchanged price: the venue places a new
  order.
- **A fill that races the replace adds to your order.** The new order has the full
  size you asked for, whatever just filled.
- **If one order no longer rests, the whole batch fails.** That order's reason is
  `DERIVERSE_NOT_RESTING`. Send the others again.
- **Just after an order is accepted or replaced, a replace of it can be refused
  `DERIVERSE_NOT_RESTING` although it rests.** The endpoint checked it against a
  slightly older state. Send it again.
- **Send one replace per order at a time.** Wait for its answer before you modify
  or cancel that order. To cancel without waiting, use `cancel_all_orders` with no
  side and `strategy_only` false: one transaction that takes off whatever rests.
- **Do not mix post-only and plain orders** in one call.
- **`INFLIGHT_TIMEOUT` means "not known yet".** The node gives up after about 25
  seconds, but the replace can still land.

### Replacing a ladder

`submit_order_list` with `deriverse_mass_replace` takes off every order the
wallet has on the instrument and places up to 32 new ones, in one transaction:

```rust
// GTC post-only LIMIT orders, all on one instrument.
let params = serde_json::from_value(serde_json::json!({"deriverse_mass_replace": true}))?;
self.submit_order_list(orders, None, None, Some(params))?;
```

The old orders get `OrderCanceled` and the new ones `OrderAccepted`. If the venue
refuses the list, the new orders get `OrderRejected` and the old ones stay.

- **It takes off everything the wallet has on that instrument**, orders placed by
  another process included.
- **To keep some orders, name the ones to take off**: add
  `"deriverse_take_off": ["O-1", "O-2"]`, their client order ids, and every other
  order stays on the book with its place in the queue. The list must place at
  least as many orders on a side as it takes off there. A named order that has
  just filled is skipped, and the rest of the list goes through.
- **Send one list at a time.** A list is denied while another list, a replace or
  an order on the instrument is unanswered, and a replace is denied
  `DERIVERSE_MODIFY_IN_FLIGHT` while a list is.
- **The node's risk engine can deny a list the venue would accept**: it does not
  count the balance that the old orders free. Size each list to at most half of
  each balance, or set `bypass` in `LiveRiskEngineConfig`, which turns off all
  its pre-trade checks.
- **Prices and sizes must share a common step**, because the instruction sends
  them as multiples of one. Prices on the venue's steps are fine.

### Execution client settings

`rpc_url`, `ws_url`, `api_key_path`, `http_timeout_secs`, `program_id` and
`program_version` work as in the data client. The others:

| Field | Default | What it does |
|---|---|---|
| `keypair_path` | required | Your wallet's key file |
| `commitment` | `Confirmed` | `Confirmed` or `Finalized`; `Processed` is refused |
| `market_slippage_bps` | 50 | How far past the top of the book a MARKET order may trade |
| `priority_fee_microlamports` | 1,000 | Solana priority fee per compute unit |
| `compute_unit_limit` | 400,000 | Compute units you pay priority for, used or not |
| `order_state_interval_secs` | 5 | How often resting orders are re-read from the chain, to catch a fill the stream missed |
| `signature_poll_interval_ms` | 500 | How often a transaction's status is read while the stream has not answered |
| `blockhash_refresh_ms` | 0 | 100 to 2,500 keeps a recent blockhash ready, which saves a round trip per order; 0 reads one for each |
| `skip_preflight` | `false` | Skips the simulation before a send. A refused order then lands, fails and pays its fee |
| `send_rpc_url`, `send_api_key_path` | none | A separate endpoint for sending transactions, and its key |
| `fallback_rpc_url` | `https://api.mainnet-beta.solana.com` | Where a cancel goes when `rpc_url` or `send_rpc_url` fails; name one that is not your `send_rpc_url`. `None` turns it off; set that when `rpc_url` is a local fork of mainnet |
| `fallback_api_key_path` | none | The key of a fallback endpoint you name |
| `fallback_after_ms` | 2,000 | How long a cancel, or a check of a transaction's status, waits on a silent endpoint before the other one is asked; at least 100. After an error the other is asked at once, or 2 s later by a cancel that is being sent again; a read answered with HTTP 429 is first tried again, within that wait |
| `memo_tag` | `false` | Adds a memo naming this software and its version to each transaction |
| `leverage` | none | Perpetuals only |

At the defaults a transaction costs 5,400 lamports: 5,000 of base fee and 400 of
priority fee.

### Known limits

- **An outage of `rpc_url`.** New orders and replacements are refused until it
  answers. With `blockhash_refresh_ms` set, one sent in the first five seconds
  stays pending instead and can still land. Cancels go through
  `fallback_rpc_url`. With that set to `None`, resting orders stay on the book and
  can fill; cancel them with `drv-spot-order cancel --rpc-url <another endpoint>`.
- **A crash with an order in flight.** The next start does not follow it up. Check
  the wallet's orders on the venue.
- **Late fills.** When the stream misses a fill, or Solana cuts a long
  transaction's logs, the client finds it by re-reading the chain, usually within
  15 seconds.
- **Orders stuck as `ACCEPTED`.** If a fill's logs are cut while the wallet has
  orders on several instruments, the node may never hear of that fill, and a
  cancel of the order is denied.
- **A wrong `FILLED`, in a rare case.** When a fill's logs are cut, the client
  relies on the venue's count of your filled orders. If something else trades on
  the same wallet, its fill can be taken for one of your orders that left the book
  at that moment. Give the node a wallet of its own.
- **Orders that come back as external.** After a replace or a ladder whose logs
  were cut, a new order can reach the node as an external order. Do not set
  `filter_unclaimed_external_orders`, or the node ignores its fills.
- **`cancel_all_orders` cancels the orders the client knows.** Until the next
  re-read, it misses one from such a replace
  ([#66](https://github.com/cryptomaltese/deriverse-nt-community/issues/66)).
- **No positions from the venue.** The node's position is what your fills built;
  a balance you moved elsewhere does not show.

The rest are in the [issues](https://github.com/cryptomaltese/deriverse-nt-community/issues).

## What the adapter trusts

Everything the adapter knows comes from the RPC endpoint you configure and, for a
cancel or a transaction's outcome after that one failed, from `fallback_rpc_url`:
Solana's public endpoint, unless you name another or turn it off. Nothing is
checked against a second source. A bad endpoint can misstate prices,
token decimals, fills and balances, and so change what your orders do. It cannot
sign for you, alter a signed transaction or send your orders to another program.

Use an endpoint you would trust with the wallet, over `https` and `wss`.
[SECURITY.md](SECURITY.md#what-an-rpc-endpoint-can-do) has the full list.

## Quoter example

[`examples/quoter`](examples/quoter/README.md) is a two-sided post-only market
maker for `WSOL-USDC.DERIVERSE`. It takes its reference price from Hyperliquid's
SOL perpetual, keeps its SOL holding inside a band, and stops at the loss limits
you set. `dry-run` sends nothing; `run`, with `--keypair <path>` as well, trades.

```sh
cargo build --release --locked -p deriverse-quoter
target/release/drv-quoter dry-run --config examples/quoter/config/example.toml
```

It is a worked example, not a profitable strategy. In a four-hour mainnet run on
2026-12-11 it lost 1.79 bps of the volume it traded, network fees included; the
fees alone were 1.83 bps.

## Operator tools

Run them from a clone, with `cargo run --bin <name> --`, or `--example` for the
last two. Each one's options are at the top of its source file.

| Tool | What it does | Sends transactions |
|---|---|---|
| [`drv-probe`](bin/probe.rs) | `version` checks the endpoint, `account` prints the top of the book, `soak` tests the live feed | No |
| [`drv-capture`](bin/capture.rs) | Saves an account snapshot as a test fixture | No |
| [`drv-setup`](bin/setup.rs) | `keygen`, `check`, `init-deposit` | `init-deposit` |
| [`drv-spot-order`](bin/spot_order.rs) | Places, cancels or replaces an order without Nautilus | Yes |
| [`drv-exec-live`](bin/exec_live.rs) | Tests the execution client on mainnet | Yes |
| [`drv-node`](examples/node.rs) (example) | Tests a whole node on mainnet, one scenario a run | Yes |
| [`drv-mass-replace-tx`](examples/mass_replace_tx.rs) (example) | Prints unsigned ladder transactions to simulate | No |

They all take `--rpc-url`, `--ws-url` and `--api-key-file`. Write a space before
a flag's value, not `=`.

## Build and test

```sh
cargo build --locked
cargo test --locked              # the adapter; no network or key needed
cargo test --locked --workspace  # and the quoter
```

The design is specified in
[`spec/deriverse-adapter.md`](spec/deriverse-adapter.md), and what each release
changed and how it was tested is in [CHANGELOG.md](CHANGELOG.md).

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). To
report a vulnerability, see [SECURITY.md](SECURITY.md).

## License

[MIT](LICENSE)
