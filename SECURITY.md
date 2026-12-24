# Security

## Reporting a vulnerability

Report it privately, through GitHub: on this repository's **Security** tab,
choose **Report a vulnerability**. Do not open a public issue or a pull
request for a vulnerability.

Say what you found, at which commit or version, and how to reproduce it.
Leave API keys, key files and wallet secrets out of the report.

## Scope

In scope: the code of this crate, as it is in this repository.

Out of scope: the Deriverse program and its endpoints, NautilusTrader, Solana
and RPC providers. Report those to their own maintainers.

The next section says what an RPC endpoint can do to an operator by design. A
way for an endpoint, or for anyone else, to do more than it says is in scope.

## What an RPC endpoint can do

The adapter reads everything from the endpoint you configure and checks nothing
against a second source. On `http` or `ws`, anyone on the network path can do
the same. A hostile or faulty endpoint can:

- misstate token decimals, which scales the quantity of an order or a deposit;
- point a symbol at another market;
- misstate the book, which moves a MARKET order's price bound;
- forge or hide fills, cancels, rejections and balances, over `rpc_url` or
  `ws_url`;
- defeat the spend caps of the bundled tools, which use its prices and decimals;
- stop an instrument's quotes, with a slot far in the future, without the feed
  being flagged `DEGRADED`;
- stop the execution client's sends, with a block height far in the future;
- corrupt the client's table of resting orders, or stop the client in a build
  with overflow checks, with a quantity near the `i64` limit;
- give a new order the outcome of an identical one sent before a restart, by
  serving the same blockhash again.

A separate send endpoint (`send_rpc_url`) can only delay or drop a transaction,
or report as refused one that it forwarded and that can still land.

No endpoint can:

- add or change a signer, or alter a signed transaction;
- change the program, which comes from your config;
- add an instruction to a transaction;
- make one submit sign twice;
- receive an API key meant for another origin: a redirect there is refused;
- put control characters in an order event or a node's log. Line separators and
  bidirectional characters do pass
  ([#17](https://github.com/cryptomaltese/deriverse-nt-community/issues/17)), and
  so do DEL and the C1 range in the error lines of `drv-setup` and
  `drv-spot-order`.

Some accounts go into a transaction as the endpoint gave them: an instrument's
maps account and lookup table, and a deposit's vault and mint. The venue's
program refused each wrong one that was tried in simulation on 2026-12-02: the
[README of v0.4.0](https://github.com/cryptomaltese/deriverse-nt-community/blob/v0.4.0/README.md#what-the-adapter-trusts)
lists the cases, and what was not tried.

## No bounty

There is no bounty. Reports are handled on a best-effort basis.
