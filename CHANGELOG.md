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
- `drv-models` `v0.2.74`, a git dependency pinned by commit. For that reason the crate is not
  on crates.io.

### Verified

- 248 tests (`cargo test --locked`); they need no network.
- The golden instruction fixtures regenerate byte-identical under `@deriverse/kit` `1.0.77`.
- Live on Solana mainnet on 2026-12-01, at commit `5664093`, against the on-chain program as
  the venue last changed it at slot 475,835,000 (2026-11-30 16:49 UTC). The commits of this
  release after `5664093` change documentation only.
  - Through the client (`drv-exec-live`): a GTC order denied locally; an IOC that cannot
    match, canceled at no cost; a 0.02 WSOL IOC buy, filled; a 0.02 WSOL MARKET sell, filled.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled; a 0.02 WSOL IOC buy, filled.
  - The fee on each fill was 0.65 to 0.66 bps of its value (the README gives the formula).

  Transactions:

  | Run | Signature |
  |---|---|
  | client, IOC buy | `3sUDyerf2R9ffze4RdE1ytVdqJ64r3dfX6jpjqGbxRmMsb6WiTuQB9UhHgtqjyDePrC8R79sTudHCWAay67wKwnH` |
  | client, MARKET sell | `4bvbp4cHVfjjwD9TvMH3yGx4bEdHUDjATEaoK34A4jnRooPqANRYVNRruP3SVNdYrzyANyCTDGkstcpzmbCKKWxp` |
  | node, IOC buy | `5XT9NCVkBA5q9VjwVHwBZ5CeAF37vmJkyTmrs8NZVmGzbD3jRmNtrAA66G1etc7LzHDZEQoUr6bMBWrpgEWLAwzE` |

### Not in this release

- Perpetuals (the venue has no perp market), resting orders, cancel and modify, maker fills.
- Trade ticks, order book deltas and depth, bars, funding.
- Python bindings.

### Known limits

The README states each where it applies: what the adapter trusts and what an endpoint that
abuses that trust can do (§ What the adapter trusts), the feed's health flag and what it
does not see (§ Data-only), a transaction that confirms slowly and an order left in flight
(§ Execution), and what is not implemented (§ Using Deriverse from a Nautilus strategy).
