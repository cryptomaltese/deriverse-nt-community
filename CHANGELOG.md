# Changelog

## 0.1.0 (2026-12-01)

The first tagged release. Spot only, taker only.

### What is in it

- **Data client.** Quotes (`QuoteTick`) for every spot instrument subscribed, from the
  instrument account over `accountSubscribe`, with a snapshot read at subscribe and at every
  `connect`, a snapshot check each interval, and a per-instrument health flag.
- **Execution client.** LIMIT IOC and MARKET orders on spot instruments, as signed v0
  transactions. Fills and the fee come from the order's own transaction logs. An order the
  client does not support is denied locally, with NautilusTrader's own reason codes, and
  nothing is sent. A transaction's expiry is proven on chain before its order is canceled.
- **Operator tools.** `drv-setup`, `drv-probe`, `drv-capture`, `drv-spot-order`,
  `drv-exec-live`, and the `drv-node` example, which runs one order through a `LiveNode`.
- **The spec.** [`spec/deriverse-adapter.md`](spec/deriverse-adapter.md).

### Builds against

- NautilusTrader's Rust crates `0.68.0` (`2.0.0rc9`), from crates.io.
- Rust `1.99.1`. `Cargo.lock` is committed: build and test with `--locked`.
- `drv-models` `v0.2.74`, a git dependency. For that reason the crate is not on crates.io.

### Verified

- 241 tests (`cargo test --locked`); they need no network.
- The golden instruction fixtures regenerate byte-identical under `@deriverse/kit` `1.0.77`.
- Live on Solana mainnet on 2026-11-30, at commit `cbd2e5e`, against the program the venue
  redeployed on 2026-11-26. The commits of this release after `cbd2e5e` change documentation
  only.
  - Through the client (`drv-exec-live`): a GTC order denied locally; an IOC that cannot
    match, canceled at no cost; a 0.02 WSOL IOC buy, filled; a 0.03 WSOL MARKET sell, filled.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled; a 0.02 WSOL IOC buy, filled.
  - The fee on each fill was 0.66 bps of its value, as the README's formula gives.

  Transactions:

  | Run | Signature |
  |---|---|
  | client, IOC buy | `2gLpYCmJn9PRssACCPykqkfZEoRrrXpgv5hMhBDB4GFTL9KjR8TUUkVn6Mkdm1zjQ9cQizzZR9UwXbHavUBShwvP` |
  | client, MARKET sell | `YowkWXKgAdc92FGHeaC8hZXN193LchPjW8rHAFzuyvQZRwepXspwfKySEJDHVYE4pvJQk6QL5FQVWyEtwTAktZQ` |
  | node, IOC buy | `58MgLnm1LemndNu6P2gqWXHKcBbRL4TfXTEMj3KNW8s5H7fkopoQDyn3uuVn6xBEdyeL8365u9D7CmWguciv5qqW` |

### Not in this release

- Perpetuals (the venue has no perp market), resting orders, cancel and modify, maker fills.
- Trade ticks, order book deltas and depth, bars, funding.
- Python bindings.

### Known limits

The README states each where it applies: the feed's health flag and what it does not see
(§ Data-only), a transaction that confirms slowly and an order left in flight (§ Execution),
and what is not implemented (§ Using Deriverse from a Nautilus strategy).
