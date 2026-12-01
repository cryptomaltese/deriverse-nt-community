# Deriverse Nautilus Trader adapter — design spec

2026-08-07. Repo: `cryptomaltese/deriverse-nt-community` (package
`deriverse-nt`, lib `deriverse_nt`).
Venue sources cited below live in the research clone set (`deriverse/kit`,
`deriverse/kit-example`, `deriverse/drv-smart-contract-common`). Line
citations hold at kit 1.0.76 = `5f17de8`, drv-models v0.2.74 = `450f3d0`,
NT `nautilus-*` 0.68.0 (`v2.0.0rc9`).

---

## 1. Model

### 1.1 Venue

Deriverse is a fully on-chain CLOB on Solana. There is no gateway, no venue
REST API, and no venue WebSocket:

- Market data = Solana RPC `accountSubscribe` on program accounts.
- Every order/cancel = a signed Solana v0 transaction to the venue program.
- Fills/events = Solana transaction logs (`Program data: <base64>` lines).

### 1.2 Crate layout

```
deriverse-nt-community/
├── src/
│   ├── lib.rs
│   ├── config.rs            DeriverseDataClientConfig / DeriverseExecClientConfig
│   ├── factories.rs         DeriverseDataClientFactory / DeriverseExecutionClientFactory
│   ├── common/              consts.rs, enums.rs, symbol.rs
│   ├── rpc/                 JSON-RPC HTTP client + WS subscription client
│   ├── decode/              account + log decoding (drv-models structs)
│   ├── tx/                  instruction build → v0 tx → sign → send → confirm
│   ├── data.rs              DeriverseDataClient (DataClient impl)
│   ├── execution.rs         DeriverseExecutionClient (ExecutionClient impl)  [spot: M1c; perp: M1b]
│   └── python/              PyO3 bindings: config, factories, mod          [M1b]
├── tests/                   fixtures + golden-encoding + client tests
└── bin/                     probe / capture / setup / drv-spot-order operator binaries
```

Rust decode source of truth: `drv-models` — git dependency on
`https://github.com/deriverse/drv-smart-contract-common` (crate
`crates/models`, package name `drv-models`), pinned by `rev` to the commit of
release tag v0.2.74, by the https URL (never their ssh remotes). All
account/log/instruction structs below are `#[repr(C)]` `bytemuck::Pod` types
consumed from that crate, not re-declared.

### 1.3 Instrument account (the market-data account)

One account per instrument carries header BBO + funding + four `MARKET_DEPTH`
ladders. Struct: `InstrAccountHeader`
(`drv-smart-contract-common/crates/models/src/state/instrument.rs`).
Header fields:

| Field | Type | Meaning |
|---|---|---|
| `discriminator` | `Discriminator{tag, version}` | account tag (`AccountType::Instr = 7`) + program version |
| `instr_id` | `InstrId` | instrument id |
| `mask` | `InstrMask` | `PERP = 0x4000_0000`, `READY_TO_PERP_UPGRADE = 0x0100_0000` |
| `asset_token_id`, `crncy_token_id` | `u32` | token registry ids |
| `asset_token_decs_count`, `crncy_token_decs_count` | `u32` | token decimals |
| `asset_mint`, `crncy_mint` | `Pubkey` | SPL mints |
| `dec_factor` | `i64` | asset↔crncy decimal conversion factor |
| `best_bid`, `best_ask` | `i64` | spot TOB prices (raw scaled) |
| `perp_best_bid`, `perp_best_ask` | `i64` | perp TOB prices (raw scaled) |
| `perp_funding_rate` | `f64` | current funding rate (units unverified pre-launch; §1.7) |
| `perp_funding_rate_time` | `u32` | last funding recalculation time |
| `perp_underlying_px` | `i64` | index/underlying price used in calculations |
| `slot`, `perp_slot` | `u32` | last writable-access slots (spot / perp) |
| `lut_address` | `Pubkey` | instrument address-lookup table (tx assembly, §1.6) |
| `maps_address` | `Pubkey` | order-book maps account (a `NewSpotOrder` account meta, §1.4) |
| `max_leverage` | `f64` | dynamic max leverage |
| `perp_clients_count` | `u32` | reserved perp seats |
| `counter` | `i64` | order-id counter |
| `log_seq_no` | `i64` | per-instrument log sequence head |

Ladder region: directly after the header, four contiguous arrays of
`MARKET_DEPTH` × `LineQuotes { px: i64, qty: i64 }`
(`state/types.rs`), 16 bytes per level, zero `px` terminates a ladder:

```
offset(level i, ladder k) = INSTR_HEADER_LEN + k·(MARKET_DEPTH·16) + i·16
k = 0 spot_bids, 1 spot_asks, 2 perp_bids, 3 perp_asks
```

Reference decode: `kit/src/engine/index.ts` (~lines 815–860). The header+ladder
region is the first `INSTR_SNAPSHOT_LEN` bytes; the rest of the account
(RB-tree book internals) is not decoded.

Scaling (kit `constants.ts`): prices divide by `DF`;
quantities divide by `10^asset_token_decs_count`; crncy amounts by
`10^crncy_token_decs_count`.

QuoteTick mapping: `bid = ladder[k_bid][0].px`, `bid_size =
ladder[k_bid][0].qty` (spot ladders for spot instruments, perp ladders for
perp), `ts_event` per Invariant 1, `ts_init` local. The header
`best_bid`/`best_ask` fields are not read. A level-0 price or size that a
Nautilus `Price` or `Quantity` of the instrument's precisions does not hold (a
size below zero, a value past its range) is no quote and one `error` record.

### 1.4 Instructions (the order path)

Instruction data = the tag-prefixed `Pod` struct's little-endian bytes
(`crates/models/src/instruction_data.rs`); instruction numbers and minimum
account counts in `crates/models/src/instruction_constants.rs`. Account metas
are assembled per instruction from PDAs + the instrument's LUT — porting SoT:
`kit/src/engine/{perp-instructions.ts, spot-instructions.ts,
instructions.ts, context-builders.ts, account-helpers.ts}` (builders
`buildNewPerpOrderInstruction`, `buildPerpOrderCancelInstruction`,
`buildPerpMassCancelInstruction`, `buildPerpQuotesReplaceInstruction`,
`buildPerpChangeLeverageInstruction`, `buildPerpDepositInstruction`,
`buildPerpBuySeatInstruction`, `buildPerpSellSeatInstruction`,
`buildNewSpotOrderInstruction`, `buildSpotOrderCancelInstruction`,
`buildDepositInstruction` — the last in `instructions.ts`, with account
metas conditional on account existence / community / referral branches).
`PerpWithdraw` has no kit builder; its encoding truth is the
`PerpWithdrawData` struct alone (`instruction_data.rs:305`).

Client PDAs seed as `[u32-LE version, u32-LE AccountType tag, signer pubkey]`
(kit `account-helpers.ts:174–180`); instrument PDAs seed as `[u32-LE
version, u32-LE tag, u32-LE asset_token_id, u32-LE crncy_token_id,
drvs_authority]`, token PDAs as `[mint with version at bytes 28..32,
drvs_authority]`. The account discriminator and `findAccountsByTag`'s memcmp
order `{tag, version}`.

| Instruction | # | Min accts | Data struct |
|---|---|---|---|
| NewSpotOrder | 12 | 14 | `NewSpotOrderData { tag, ioc, order_type, side, instr_id, price, amount, edge_price }` |
| SpotOrderCancel | 13 | 10 | `SpotOrderCancelData { tag, side, instr_id, order_id }` |
| Deposit | 7 | 9 | `DepositData { tag, competition_id, deposit_all, padding_u8, token_id, amount, lut_slot, ref_id, custom_id }` |
| NewPerpOrder | 19 | 21 | `NewPerpOrderData { tag, ioc, leverage, order_type, side, instr_id, price, amount, edge_price }` |
| PerpOrderCancel | 30 | 20 | `PerpOrderCancelData { tag, side, instr_id, order_id }` |
| PerpMassCancel | 36 | 20 | `PerpMassCancelData { tag, instr_id }` |
| PerpQuotesReplace | 42 | 21 | `PerpQuotesReplaceData { tag, bump, order_type, bail_on_order_not_found, mask: QuoteMask, instr_id }` + up to 12 `QuoteOrder { new_price, new_qty, old_id }` |
| PerpChangeLeverage | 37 | 20 | `PerpChangeLeverageData { tag, leverage, instr_id }` |
| PerpDeposit | 11 | 19 | `PerpDepositData { tag, instr_id, amount }` |
| PerpWithdraw | 3 | 20 | `PerpWithdrawData { tag, padding_u8, padding_u16, instr_id, amount }` |
| BuyMarketSeat | 47 | 20 | `BuyMarketSeatData { tag, instr_id, edge_price, amount }` |
| SellMarketSeat | 48 | 20 | `SellMarketSeatData { tag, instr_id, edge_price }` |

Order semantics (`state/types.rs`): `OrderType { Limit = 0, Market = 1,
MarginCall = 2, MakerOnly = 3, MakerPriceDeviation = 4 }`. The spot client
sends `order_type = 0` and `edge_price = 0` only.
Perp sends 0|1 (`NewPerpOrderArgsSchema`: "0 - Limit, 1 - Market").
`side: 0 = Bid, 1 = Ask`, `ioc: u8` flag,
`leverage: u8` 1–100, isolated only (0 = venue max), `edge_price` = slippage bound for
`order_type = 1`. Spot rules the program applies; its rejections surface at
its own preflight simulation (Invariant 15):

| Rule | Outcome |
|---|---|
| limit price inside the band, ±9.375% (`trading_limitations::MAX_DEVIATION = 10_000`) of the band reference (mid or EMA, open: §7) | else `InvalidPrice` (131) |
| sell quantity ≤ holdings; never clamped | else `InsufficientFunds` (132) |
| instr 0 quantity ≥ `20_000_000` raw (0.02 WSOL); not stepped | else `InvalidQuantity` (130, `errors.rs:193–201`) |
| limit price quantized to the step (kit `utils.ts:27` `getSpotPriceStep`): bids floor, asks ceil | placed at the quantized price (instr 0: bid 100.123456789 → 100.12, ask 106.9999 → 107.00) |
| an IOC (`ioc = 1`) matches at least one level | else the instruction fails `NoTradeIOC` (210, drv-models `errors.rs:377`); preflight rejects it and nothing lands |

Quantities are `CappedI64`; scaling splits per instruction:
order `amount`/`qty` fields scale by `10^asset_token_decs_count` (kit
`spot-instructions.ts:142`, `perp-instructions.ts:346`);
`PerpDeposit`/`PerpWithdraw` amounts scale by `10^crncy_token_decs_count`
(`perp-instructions.ts:237`); spot
`Deposit.amount` scales by the deposited
token's registry decimals keyed by `token_id` (`10^decs` via `tokenDec`,
kit `instructions.ts:92,133`).

NT order mapping (spot; perp: M1b). An order of a `submit_order_list` is
DENIED by that row, before any other; any other order is DENIED by the first
DENIED row it meets, in row order (Invariant 6); the reason is the rendered
`OrderDeniedReason` (NT `model/src/events/order/denied_reason.rs`).

| NT order | Venue encoding |
|---|---|
| client not connected | DENIED `SUBMIT_FAILED: not connected` |
| perp-typed instrument (until M1b) | DENIED `VALIDATION_FAILED: perpetual instruments are not tradable` |
| instrument outside the directory | DENIED `INSTRUMENT_NOT_FOUND: <instrument id>` |
| `post_only = true` | DENIED `UNSUPPORTED_POST_ONLY` |
| `reduce_only = true` | DENIED `UNSUPPORTED_REDUCE_ONLY` |
| `quote_quantity` | DENIED `UNSUPPORTED_QUOTE_QUANTITY` |
| `LIMIT` + `IOC` | `order_type = 0`, `ioc = 1`, `price` = order price |
| `MARKET` + `IOC` or `GTC` | `order_type = 0`, `ioc = 1`, `price = P_mkt` |
| `LIMIT` or `MARKET` + any other TIF | DENIED `UNSUPPORTED_TIME_IN_FORCE: <TIF>` |
| any other order type | DENIED `UNSUPPORTED_ORDER_TYPE: <type>` |
| an encodable order whose wire quantity ≤ 0 (Invariant 13) | DENIED `VALIDATION_FAILED: quantity rounds to zero at the asset token's decimals` |
| each order of a `submit_order_list` | DENIED `UNSUPPORTED_ORDER_LIST: one order per transaction` |

`P_mkt`, integer arithmetic over the spot level-0 `bid`/`ask` `px` of a
`get_account_info(instr, data_slice = (0, INSTR_SNAPSHOT_LEN))` read made for this
submit, `b = market_slippage_bps`: buy `⌈ask·(10 000 + b) / 10 000⌉`, sell
`⌊bid·(10 000 − b) / 10 000⌋`; no two-sided book ⇒ §1.9 pre-send row.

### 1.5 Transaction logs (the fill path)

Log lines with prefix `Program data: ` carry base64-encoded tag-prefixed
`Pod` reports (`crates/models/src/log.rs`; reference decoder
`kit/src/engine/logs-decoder.ts`). Tags the adapter decodes
(`log.rs` tag module):

| Tag | Report struct | Adapter use |
|---|---|---|
| 10 `SPOT_PLACE_ORDER` | `SpotPlaceOrderReport { tag, ioc, side, order_type, client_id, order_id, qty, price, instr_id, time, seq_no }` | `P`, §1.9 |
| 11 `SPOT_FILL_ORDER` | `SpotFillOrderReport { tag, side, client_id, order_id, qty, crncy, price, rebates, seq_no }`; `side`, `client_id`, `order_id` are the matched resting order's; a spot-pool line has `client_id = 0`, `order_id = 0`, `rebates = 0` and a price off the step | `F`, §1.9 |
| 12 `SPOT_NEW_ORDER` | `SpotNewOrderReport { tag, side, qty, crncy, seq_no }`: a remainder rests; no `order_id` | `N`, §1.9 |
| 13 `SPOT_ORDER_CANCEL` | `SpotOrderCancelReport` | M1a acceptance: cancel proof |
| 15 `SPOT_FEES` | `SpotFeesReport { tag, ref_client_id, fees, ref_payment, seq_no }`, `fees` in crncy raw | commission, §1.9 |
| 18 `PERP_PLACE_ORDER` | `PerpPlaceOrderReport { tag, ioc, side, order_type, client_id, order_id, perps, price, instr_id, leverage, time, seq_no }` | `OrderAccepted` + venue-order-id binding |
| 19 `PERP_FILL_ORDER` | `PerpFillOrderReport { tag, side, client_id, order_id, perps, crncy, price, rebates, seq_no }` | `OrderFilled` |
| 20 `PERP_NEW_ORDER` | `PerpNewOrderReport { tag, side, perps, crncy, seq_no }` | resting-remainder bookkeeping |
| 21 `PERP_ORDER_CANCEL` | `PerpOrderCancelReport { tag, side, client_id, instr_id, time, order_id, perps, crncy, seq_no }` | `OrderCanceled` |
| 22 `PERP_ORDER_REVOKE` | `PerpOrderRevokeReport` | `OrderCanceled` (engine-side revoke) |
| 23 `PERP_FEES` | `PerpFeesReport { ref_client_id, fees, ref_payment, seq_no }` | fill commission |
| 24 `PERP_FUNDING` | `PerpFundingReport { client_id, instr_id, time, funding, seq_no }` | funding payment attribution |
| 26 `PERP_MASS_CANCEL` | `PerpMassCancelReport` | mass-cancel confirmation |
| 28 `PERP_CHANGE_LEVERAGE` | `PerpChangeLeverageReport` | leverage-applier confirmation |

Instrument-scoped reports carry `seq_no: i64`, one sequence per instrument
shared by all clients (head: the header's `log_seq_no`).

A crossing order logs one tag-11 line per resting order or pool fill
matched. Crossing-IOC
shape: PLACE `ioc = 1`, FILL (resting order), FILL (pool), FEES, no NEW.

Venue order-id binding (the venue has no client-order-id field): §1.9.
`TxRecord { signature, venue_order_id:
Option<i64>, last_valid_block_height }` (Invariant 11): `drv-spot-order`
binds `venue_order_id`; the execution client leaves it `None`.

### 1.6 Transaction pipeline

`tx/` implements, in order (reference:
`kit-example/src/lib/transactions.ts` + `solana.ts`):

1. Build instruction(s): data bytes (§1.4) + account metas.
2. Assemble a v0 transaction message; compress with the touched
   instrument's `lut_address` table.
3. Set fee payer = the hot wallet; set lifetime from a
   `getLatestBlockhash { blockhash, last_valid_block_height }` read for this
   transaction.
4. Prepend `ComputeBudget` instructions: `compute_unit_limit`,
   `compute_unit_price` (priority fee) from config.
5. ed25519-sign with the hot-wallet keypair.
6. `sendTransaction` (skip_preflight = false, preflightCommitment = `commitment`).
7. Confirm by signature polling: `getSignatureStatuses([sig])`
   (`searchTransactionHistory: false`, recent-status cache) on an interval
   until `confirmed`, then `getTransaction` for its logs (status `err` →
   `Confirmed.err`); a poll that sees `confirmed` and whose `getTransaction`
   returns nothing ends in neither failure nor `Expired`, loudly, and the
   next poll starts at the status read again. Absent
   confirmation, expiry is proven when `getEpochInfo` (one atomic
   response) shows `blockHeight > last_valid_block_height` — its
   `absoluteSlot` recorded as `slot_A` — and then a ledger-backed
   `getSignatureStatuses([sig], searchTransactionHistory: true)` answered
   at `context.slot ≥ slot_A + ROOTING_MARGIN_SLOTS` returns no status. A
   cache-backed absence, or one from a node below that slot, is not proof;
   `context.slot` is never compared against `last_valid_block_height`.
   `Expired` has this one proof, whatever an earlier poll saw.
   `getTransaction` and the proof's searched read are answered only by an
   endpoint that serves transaction history: on any other, neither a
   `confirmed` transaction nor an expired one resolves. The §4 expiry-proof
   bound is that of a transaction no poll sees `confirmed`.

Send errors (`SubmitOutcome`): a JSON-RPC `error` reply (preflight or program
error) is `Rejected{reason}`, reason = its message, then each
`error.data.logs` line (taxonomy: M2); a reply with HTTP status 401, 403 or
429 is `Rejected{reason}`, reason as above when its body carries a JSON-RPC
`error`, else `HTTP <status>: <body excerpt>` (§2.1), and the send is not
repeated; every other failure (no reply, HTTP ≥ 500, an undecodable body, no
signature) leaves the transaction `Pending` (Invariant 5). Assumption: an
endpoint that answers a send with 401, 403 or 429 did not forward the
transaction.
NT events: §1.9.

Each `TxRecord` pins the `last_valid_block_height` its transaction was signed
against. In-flight states:
`Pending` (sent; may land until expiry is proven), `Confirmed(slot, logs,
err)` (landed; `err` = the on-chain transaction error, verbatim, when the
program failed), `Expired` (the only cancel-by-timeout).

### 1.7 Funding

Continuous premium funding: the funding-rate integral accrues
`(P_perp − P_asset) / 86 400` per second — a 24-hour funding period
(whitepaper; engine constant visible in `perp_funding_rate` +
`perp_funding_rate_time`). `perp_funding_rate` units are unverified until a
perp book is live (Invariant 9; emitted unit: §6). `PerpFundingReport`
(tag 24) gives per-client settled funding for attribution once live.

### 1.8 Accounts read for state

- `ClientPrimaryAccountHeader` (`state/client_primary_account_header.rs`):
  wallet binding (`wallet_address`), `id: ClientId`, client LUT
  (`lut_address`), `log_seq_no`, `assets_count`, followed by `assets_count` ×
  16-byte `AssetRecord { asset_id, temp_id, value }` rows. `asset_id`'s top
  nibble (`asset_tag`) discriminates `AssetType::{Token, SpotLp, SpotOrders,
  Perp}`; the remaining bits (`asset_id_value`) key the row. A `Token` row's
  `value` is raw `10^-decs` units of token `asset_id_value`;
  `client_spot_token_balance` selects one from the decoded records, `None`
  = no row (zero).
- `qty_target_from_balance(raw_balance, token_decs, size_step)`:
  `raw_balance` = the token's `Token` row value (`client_spot_token_balance`); `size_step`
  in `Quantity`'s display unit; an integer-space floor of the balance to the
  step (Invariant 14) → `(display_qty, raw_qty)`, only `raw_qty` reaching
  the wire; balances above `2^53` raw units hard-error. M1c's `execution.rs`
  never calls it.
- `SpotClientInfo` (`state/spots/spot_infos.rs:29–41`, 64 B): row
  `temp_id` (offset `24 + 64·temp_id`) of instrument `i`'s
  `SpotClientInfos` account (`AccountType` 12; instrument PDA, §1.4),
  one per ClientPrimary `SpotOrders` row (`asset_id_value = i`, `temp_id`;
  kit `client-queries.ts:78–93, 154–200`), read at `data_slice = (0, 24 +
  64·(temp_id + 1))`; `client ≠` header `id` ⇒ `Err`.
  Bid / ask order count = the high u16 of `bids_entry` / `asks_entry`
  (`client-queries.ts:182–185`).
- Spot `AccountState`, per token `t` of the directory's spot instruments,
  raw `10^-decs(t)` units, `[t = asset_i]` / `[t = crncy_i]` selecting the
  `SpotClientInfo` side of instrument `i`:

  ```
  R_t     = Token row value of t (0 if absent)
  A_{t,i} = [t = asset_i]·avail_asset_tokens_i + [t = crncy_i]·avail_crncy_tokens_i
  A_t     = Σ_i A_{t,i}
  O_t     = Σ_i [t = asset_i]·in_orders_asset_tokens_i + [t = crncy_i]·in_orders_crncy_tokens_i
  total_t = R_t + A_t + O_t      locked_t = O_t      free_t = R_t + A_t
  ```

  One `AccountBalance` per token, in ascending token id: two tokens whose
  tickers resolve to one currency code are two balances of that currency in
  the one `AccountState`, and the read logs a `warn` naming both.
  An active transaction with instrument `i` moves `A_{t,i}` into `R_t`; an
  order on `i` spends `R_t + A_{t,i}` (kit `types/responses.ts:73–76`). A read = one `get_account_info` of ClientPrimary, then one
  `SpotClientInfo` read per `SpotOrders` row inside the directory (a row
  outside it is skipped, one `warn`); its slot = the least
  `context.slot` over its calls, an answer that carries none counting as 0. A read
  with no ClientPrimary emits no `AccountState` and logs once at `warn`,
  naming the account. Read and emitted (`reported = true`) at connect, after each
  own `Confirmed` transaction's §1.9 events, on `query_account`, and every
  `ACCOUNT_STATE_INTERVAL_SECS`; a read is emitted only at a slot ≥ the last
  emitted read's slot and ≥ the highest `Confirmed.slot` whose §1.9 events
  are emitted.
- `PerpClientInfo { funds, perps, in_orders_funds, in_orders_perps }` and
  `PerpClientInfo2 { cost, result, bid_slot, ask_slot, px_node, mask }`
  (`state/perps/perp_infos.rs`), stored per client at `temp_client_id` index
  inside `PERP_CLIENT_INFOS*` accounts (`AccountType` 41–45); `mask` MSB =
  position side (0 long, 1 short), low byte = leverage. → NT
  `AccountState` (funds, in USDC) + `PositionStatusReport` (perps signed by
  side).
- Perp open orders (M1b): `GetClientPerpOrdersArgs`-equivalent reads
  (client order linked list) → `generate_order_status_reports` /
  `generate_mass_status`.

Instrument provider: `getProgramAccounts` filtered to
`AccountType::Instr = 7` discriminator → decode headers → one
`CurrencyPair` per instrument (spot) + (M1b) one `CryptoPerpetual` when
`mask & PERP != 0`; the token registry (`state/token.rs` / kit
`TokenStateModel`) resolves `asset_token_id` / `crncy_token_id` to mint +
decimals — it carries no ticker names. Price precision from `DF`; size
precision from `asset_token_decs_count`. Symbol grammar: `Symbol` =
`{ASSET}-{CRNCY}` for spot (mainnet instr_id 0 ⇒ `WSOL-USDC`),
`{ASSET}-{CRNCY}-PERP` for perps; `InstrumentId` = `{symbol}.DERIVERSE`;
tickers resolve via a curated mint→ticker table (WSOL, USDC), else `MINT` +
the mint's first four base58 characters; the directory drops every
instrument whose `InstrumentId` another instrument also builds, one warning
per drop naming both instruments and their mints; a ticker with an
NT built-in `Currency` uses it (USDC: precision 8), any other registers at
`min(decimals, 9)` (WSOL: 9).

### 1.9 Spot order events (M1c)

Each spot-client transaction carries exactly one `NewSpotOrder` (`ioc = 1`);
in its own confirmed logs `P` = the tag-10 line, `F` = the tag-11 lines after
`P`, `N` = a tag-12 line after `P` (with no `P`: every tag-11 line, any
tag-12 line), `fees` = Σ tag-15 `fees`; logs holding
a `Log truncated` line are truncated. A `SubmitOrder` whose order is absent
from the cache or closed is logged and emits nothing; every other submit
emits a §1.4 DENIED row's `OrderDenied` and nothing else, or
`OrderSubmitted` and then one row below;
`OrderRejected` per Invariant 6. `ts_event` of every event below and of
every §1.8 `AccountState` = wall-clock time (`UnixNanos`) at which the
response resolving it arrives; for a pre-send failure, the failure's time.

| Outcome | NT events | Ledger (Inv 11) |
|---|---|---|
| pre-send failure: MARKET with no two-sided book; a MARKET book read that fails (an error reply, no account, a failed decode), a blockhash or build error, a signature equal to another key's ledger entry (Inv 11) | `OrderRejected(DERIVERSE_NO_QUOTE)` for the first; `OrderRejected(DERIVERSE_SUBMIT_ERROR: <e>)` for the others; nothing sent | none |
| `Rejected{reason}` or `Confirmed{err: Some(e)}`, where the spot instruction failed `NoTradeIOC` (210, §1.4) | `OrderCanceled` (no venue order id) | terminal |
| any other `Rejected{reason}` (§1.6) | `OrderRejected(reason)` | terminal |
| `Expired` (§1.6 step 7) | `OrderCanceled` (no venue order id) | pruned |
| any other `Confirmed{err: Some(e)}` | `OrderRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal |
| `Confirmed{err: None}`, untruncated: `P`, `F` × k ≥ 0 each convertible by the mapping below, no `N` | `OrderAccepted(P.order_id)`, `OrderFilled` × k, then `OrderCanceled` iff `Σ F.qty < P.qty` | terminal |
| `Confirmed{err: None}`, untruncated, with log lines: no `P`, no `F` | `OrderCanceled` (no venue order id) | terminal |
| `Confirmed{err: None}`: no log lines (`meta.logMessages` null), truncated, `N` present, `F` without `P`, or an `F` the mapping below cannot convert | `OrderAccepted` + `OrderFilled` × k iff `P` exists; no terminal event; error logged | retained |
| transport failure (§1.6) | none until a row above | retained |

```
OrderFilled per F:  venue_order_id = P.order_id      side = P.side = 1 − F.side
                    trade_id = "{instr_id}-{F.seq_no}"
                    last_qty = F.qty / 10^asset_decs  last_px = F.price / DF
                    commission = fees / 10^crncy_decs (crncy) on the last OrderFilled, 0 on the others
                    liquidity_side = Taker
```

`TradeId` ≤ 36 chars (NT `model/src/identifiers/trade_id.rs:67`). Prices
come from the logs, never the NT order.

## 2. Interfaces

### 2.1 `rpc/`

```rust
pub struct DeriverseRpcClient    // JSON-RPC over HTTP; implements SolanaRpc
// new(rpc_url, program_id, commitment, timeout_secs, api_key)     [§2.7]
// methods: the SolanaRpc trait

pub struct DeriverseRpcSubscriptionClient   // JSON-RPC over WS
// new(ws_url, commitment, api_key)   [one commitment: account and logs subscriptions]
// account_subscribe(pubkey)
//   -> stream of (slot, bytes)         [base64+zstd; full account per notification]
// logs_subscribe(program_id)          [mentions: [program_id]]
//   -> stream of (slot, signature, logs)     [latency hint only]
// slot_subscribe() -> stream of slot         [liveness heartbeat]
```

`Commitment` = enum `processed | confirmed | finalized`; adapter default
`confirmed`. `DeriverseExecClientConfig::rpc_client()` is `Err` at
`processed`; the data config builds at all three.

Account data (`decode_account_data`): `["<b64>", "base64"]` or
`["<b64>", "base64+zstd"]`, the encoding read from the reply. Data longer than
`ACCOUNT_DATA_MAX` is `Err` in both; decompression stops at
`ACCOUNT_DATA_MAX + 1` bytes of output.

Rate limit: a read (every `SolanaRpc` method but `send_transaction`) answered
HTTP 429 waits and is sent again, `RATE_LIMIT_ATTEMPTS` sends in all; the last
429 is an error like any HTTP status ≥ 400. The wait is the reply's
`Retry-After` in whole seconds, at most `RETRY_AFTER_MAX`, and
`RETRY_AFTER_DEFAULT` when the header is absent or not a number of seconds.

Body excerpt: the body of an HTTP reply with an error status enters an error
or a reject reason whole when it is at most `BODY_EXCERPT_CHARS` characters,
else as its first `BODY_EXCERPT_CHARS` characters followed by
`… (<size> bytes)`.

Reconnect loop: one `tokio-tungstenite` socket at a time,
resubscribe-on-connect. A connect (TCP, TLS and the upgrade) not answered in
`CONNECT_TIMEOUT` is a failed connect. After a socket ends (a failed connect,
a close, an error, or more than 30 s without a text frame on a socket that
carries a subscription, checked at the retry tick) the next connect waits
`RECONNECT_DELAY_MIN`, doubling per socket up to `RECONNECT_DELAY_MAX`, and
`RECONNECT_DELAY_MIN` again after a socket that came up and ended
`RECONNECT_DELAY_MAX` or more after its connect began. A subscription client
runs one loop; `disconnect` ends it at its next wait, a connect in progress
included: a resubscribe pass already begun completes, on a socket that then
closes. An
error reply to a pending subscribe request (a
subscription bounce) is logged at `error` and the subscription is resent by
the retry tick, every 5 s, or the next reconnect; an error reply with no pending id is
dropped.

### 2.2 `decode/`

Pure functions:

```rust
pub struct InstrSnapshot {
    pub slot: u64,
    pub header: InstrAccountHeader,          // drv-models
    pub spot_bids: heapless ladder [Level { px, qty }; ≤ MARKET_DEPTH],
    pub spot_asks: …, pub perp_bids: …, pub perp_asks: …,
}
pub fn decode_instr_account(bytes: &[u8], slot: u64, expected_version: u32) -> Result<InstrSnapshot>;
pub fn decode_program_data_line(line: &str) -> Option<DeriverseLogEvent>;  // §1.5 tags
pub fn decode_client_primary(bytes: &[u8], expected_version: u32)
    -> Result<(ClientPrimaryAccountHeader, Vec<AssetRecord>)>;             // AccountType::ClientPrimary, §1.8
pub fn client_spot_token_balance(records: &[AssetRecord], token_id: u32)
    -> Option<i64>;                                                        // §1.8
pub fn qty_target_from_balance(raw_balance: i64, token_decs: u32, size_step: f64)
    -> Result<(f64, i64)>;                                                 // integer-space floor, §1.8, Invariant 14
pub fn spot_orders_records(records: &[AssetRecord]) -> Vec<(u32, u32)>;   // (instr_id, temp_id) of SpotOrders rows, §1.8
pub fn spot_client_info(bytes: &[u8], expected_version: u32, instr_id: u32, temp_id: u32)
    -> Result<SpotClientInfo>;                                             // AccountType::SpotClientInfos, §1.8
pub fn decode_perp_client_info(bytes: &[u8], expected_version: u32, temp_id: u32) -> Result<PerpClientInfo>;   // AccountType 41 [M1b]
pub fn decode_perp_client_info2(bytes: &[u8], expected_version: u32, temp_id: u32) -> Result<PerpClientInfo2>; // AccountType 42 [M1b]
```

`DeriverseLogEvent` = the tag union over the §1.5 report structs.

`expected_version` is the configured `program_version` (§2.5);
`spot_client_info` also checks `instr_id` and the row bound (Invariant 7).

### 2.3 `tx/`

```rust
pub struct TxBuilder { … }        // §1.6 steps 1–5, pure up to signing
pub struct TxSender { … }         // steps 6–7
pub fn qty_to_raw(qty: f64, decs: u32) -> i64;   // display qty -> raw wire units, rounds; Invariant 13
pub enum TxOutcome {
    Confirmed { slot: u64, logs: Vec<String>, err: Option<String> },  // err = on-chain tx error, verbatim
    Expired,
}
```

The v0 transaction wire format is hand-rolled; `solana-pubkey` supplies
the `Pubkey` type and PDA derivation (no solana-sdk dependency). `build_signed_tx(...) ->
VersionedTransaction` is byte-identical to `@deriverse/kit`'s for identical
`(keypair, blockhash, order)`.

### 2.4 Clients and factories

`DeriverseDataClient` implements `DataClient`
(`nautilus_common::clients`, `#[async_trait(?Send)]`): `connect` sends one
`DataEvent::Data(Data::Instrument)` per directory instrument before any
subscription, and `request_instrument(s)` answer from that set
(`request_instrument`: exactly one instrument id, else `Err`); required
methods + `subscribe_quotes` (per instrument of the command: accountSubscribe
on the instrument account → `QuoteTick`; an instrument outside the directory
fails alone, and the `Err` is a `SubscriptionError` listing the instruments
subscribed) and, post-launch, `subscribe_funding_rates`.
`unsubscribe_quotes` is not implemented: a quote subscription is held until
`reset` (Invariant 18), and a `subscribe_quotes` of an instrument already
held adds no drain and no `accountSubscribe`. A subscription's drain starts
at `subscribe_quotes` while connected, and at `connect` for each one held.
The data client's `FeedFreshness` handle holds, per instrument, `last_slot`
(Invariant 1), the last emitted quote's top prices (Invariant 3),
`contradictions` and the degraded flag (Invariant 2);
`FeedFreshness::new(0)` is `Err`.

`DeriverseExecutionClient` implements `ExecutionClient` around
`ExecutionClientCore` with `OmsType::Netting`, `AccountType::Cash`,
`base_currency = None`; `AccountId` = the
`DeriverseExecutionClientFactory::new(account_id)` argument; `TraderId` = the
`create` argument (the node's). Perp (M1b)
is a second, `Margin`-typed core. Spot methods (M1c; account state §1.8):

| Method | Behaviour |
|---|---|
| `submit_order` | §1.4 mapping, §1.9 events |
| `submit_order_list` | the §1.4 `UNSUPPORTED_ORDER_LIST` row per order, and no other row |
| `modify_order` | `OrderModifyDenied(DERIVERSE_NOTHING_RESTS)`, `venue_order_id` = the command's, else the cached order's, `causation_id` = the command's id |
| `cancel_order`, `batch_cancel_orders`, `cancel_all_orders` | one `OrderCancelDenied(DERIVERSE_NOTHING_RESTS)` per targeted order (`cancel_all_orders`: the open cached orders of its instrument and side, or of both sides when the command names none), `causation_id` = the command's id (`batch_cancel_orders`: the member cancel's) |
| `query_order` | no event; a `Pending` transaction's poll resolves its order (§1.6 step 7, which states the bound and what it needs of the endpoint) |
| `query_account` | a §1.8 read |
| `generate_order_status_reports` | §1.8 `SpotClientInfo` read of the command's instrument, else of every `SpotOrders` row inside the directory: a bid or ask count > 0 ⇒ `Err(DERIVERSE_RESTING_ORDERS)`, else `Ok(vec![])`; `generate_order_status_report` ⇒ `Ok(None)` |
| `generate_fill_reports` | the session's emitted `OrderFilled`s as `FillReport`s, filtered per the command |
| `generate_position_status_reports` | `Ok(vec![])` |
| `generate_mass_status` | the trait's default (`clients/execution.rs:458–468`): the three report sets above; an `Err` propagates under the default's context |
| `retain_unresolved_submissions` | `true` (Invariant 5) |
| `provides_bulk_position_coverage` | `false`: a spot holding is a §1.8 balance, and no position report exists |

Methods left at their `nautilus-common` 0.68.0 default
(`clients/execution.rs:135–186, 305–310, 366–433`; `clients/data.rs:171, 393,
574–705`):

| Method | Default | Holds here by |
|---|---|---|
| `venue_order_ids` | `None` | an order has one venue order id, `P.order_id` (§1.9) |
| `position_reconciliation_tolerance` | 1e-8 | unread: no position is reconciled (row above) |
| `allows_reconciliation_overfill` | `false` | `Σ F.qty ≤ P.qty` (§1.9); a `FillReport` restates an emitted `OrderFilled` |
| `requires_authoritative_fills` | `false` | no `OrderStatusReport` is returned, so none infers a fill |
| `settles_contract_expirations` | `false` | spot: no contract expires |
| `batch_modify_orders` | one `modify_order` per member | each is `OrderModifyDenied` |
| `generate_order_status_report_task`, `generate_order_status_reports_task`, `generate_fill_reports_task`, `generate_position_status_reports_task` | `None` | the four report methods are awaited inline |
| `DataClient::subscribe_book_depth`, `unsubscribe_book_depth` | logged, `Ok(())` | top of book only |
| `DataClient::request_*` but `request_instrument(s)`, `request_option_chain_reference_price` included | `Err` | no history, snapshot or option request is served |

Cancel, modify, `query_order` and `generate_fill_reports` make no RPC call
and build no transaction; fills come from own-transaction confirmation
only (§1.9), no `logsSubscribe`. Perp (M1b): `modify_order` cancel-only, `cancel_all_orders` =
`PerpMassCancel`, `logsSubscribe` hints deduped by `(signature, seq_no)`.

Factories: `DeriverseDataClientFactory` / `DeriverseExecutionClientFactory`
implement `DataClientFactory` / `ExecutionClientFactory`
(`nautilus_common::factories`; `create` takes `CacheView`); configs implement
`ClientConfig` via `as_any`.

### 2.5 Config

```rust
pub struct DeriverseDataClientConfig {
    pub rpc_url: Option<String>,        // default DEFAULT_RPC_HTTP_URL
    pub ws_url: Option<String>,         // default DEFAULT_RPC_WS_URL
    pub api_key_path: Option<PathBuf>,  // §2.7; None = keyless endpoint
    pub program_id: Option<String>,     // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,   // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,         // §2.1
    pub http_timeout_secs: u64,         // default 15
    pub reconcile_interval_secs: u64,   // §3 REST reconcile timer
    pub staleness_threshold_slots: u64, // §3 heartbeat silence; 0 is Err
}
pub struct DeriverseExecClientConfig {
    pub keypair_path: Option<PathBuf>,  // secrets dir
    pub rpc_url: Option<String>,
    pub ws_url: Option<String>,
    pub api_key_path: Option<PathBuf>,  // §2.7; None = keyless endpoint
    pub program_id: Option<String>,     // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,   // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,
    pub http_timeout_secs: u64,             // default 15
    pub priority_fee_microlamports: u64,    // default 1_000 (compute_unit_price)
    pub compute_unit_limit: u32,        // budget includes crank CU
    pub signature_poll_interval_ms: u64,
    pub market_slippage_bps: u32,       // MARKET bound P_mkt, §1.4
    pub leverage: Option<u8>,           // §1.4; None = venue max
}
```

Overriding `program_id` and `program_version` together selects devnet.

### 2.6 Python interface layer (M1b)

Parity target = the stock adapters' dual layer:

- Rust `src/python/` (Lighter-narrow surface — configs, factories, registry):
  `#[pymodule] deriverse`, exposing `DeriverseDataClientConfig`,
  `DeriverseExecClientConfig`, `DeriverseDataClientFactory`,
  `DeriverseExecutionClientFactory`, URL helpers; registers factory/config
  extractors in the global PyO3 registry under `DERIVERSE`
  (`register_factory_extractor` / `register_exec_factory_extractor` /
  `register_config_extractor`).
- Python package (`config.py`, `factories.py`, `providers.py`,
  `constants.py`, `__init__.py`): `DeriverseDataClientConfig
  (LiveDataClientConfig)`, `DeriverseExecClientConfig(LiveExecClientConfig)`,
  `DeriverseLiveDataClientFactory(LiveDataClientFactory)`,
  `DeriverseLiveExecClientFactory(LiveExecClientFactory)`,
  `DeriverseInstrumentProvider(InstrumentProvider)`.
- Packaged as an out-of-distro installable ("Deriverse adapter for Nautilus"):
  a NT user configures it in a `TradingNode` exactly as they would
  Hyperliquid/Lighter, switching only class names and credentials.

### 2.7 Credential model

RPC endpoint: `rpc_url` and `ws_url` carry no credential. `rpc_url` is an
absolute `http` or `https` URL and `ws_url` an absolute `ws` or `wss` URL
(those two in lower case), each with a host that is not empty and no port
or a `u16` port;
for any other value `endpoints()`, the config's builder of that transport and
the transport's constructor (`DeriverseRpcClient::new`,
`DeriverseRpcSubscriptionClient::new`) are `Err`, and the error names the
field and no part of the value.
`api_key_path` names
a file holding one API key: visible ASCII, surrounding whitespace ignored, and
not a JSON byte array (the keypair file's format); `ApiKey::load` reads it. A
config builds a transport with the key iff it sets that transport's URL:
`rpc_client()` iff `rpc_url`, the data config's `subscription_client()` iff
`ws_url`. A transport on a default endpoint is built without the key, and
`api_key_path` with neither URL set is `Err` from every builder. The key is
sent as the `x-api-key` header of every HTTP request and every websocket
handshake of a transport built with it, and held nowhere but the `ApiKey`
(Invariant 10).

`endpoints()` of a config is `rpc <host>[:<port>] (api key)` or
`(no api key)`, followed for the data config by `, ws …` in the same form: no
other part of a URL. A bin's command line is
`[<subcommand>] [--flag <value>]… [--switch]…`, read whole by
`CliArgs::parse` (`config.rs`) before any request or file write. Every bin
takes `--rpc-url <url>`, `--ws-url <url>` and `--api-key-file <path>`, and
declares its subcommands and what each value flag takes (`Takes`: non-empty
text, one of a word list, `u32`, `u64`, `i64`, a finite number).
Errors: a first argument that is not a declared subcommand, or none where the
bin declares any; `--flag=value`; a flag the bin does not take; a value flag
without a value, with a value it does not take, or given twice; any other
argument. No error echoes a flag's value or a positional argument; a flag
is named, one the bin does not take included. Each bin writes
`endpoints: <endpoints()>` to stderr before any request, and `drv-exec-live`
writes `endpoints()` in its `run` line.

Dedicated hot wallet: the trading signer is the account owner. The ed25519
keypair loads from `keypair_path` (secrets dir). Wallet isolation is Invariant 12. Trust boundary: every Strategy the
operator loads has unconditional submit/cancel authority over this wallet;
the adapter authenticates the venue, not the Strategy. Open question,
carried not resolved:
whether Vault Mode's `vmAuthority` (instruction tags 63–71
`VmInitActivate`…`VmInitWithdrawFinalize`, withdrawal whitelist
`VmWhitelistRecord`/`VmWhitelistTag`, `kit/src/engine/vm-instructions.ts`)
can serve as a delegated trading key with withdrawal-restricted custody.

## 3. Invariants

1. Per-instrument `last_slot` (data-client tracker, §2.4) is strictly
   monotone: a notification with `slot ≤ last_slot` is dropped, no emit.
   A notification at a newer slot sets `last_slot` whether or not it emits
   a quote (a failed decode, a one-sided book, a top of book that is no
   quote, §1.3).
   `ts_event` = wall-clock receive time (`UnixNanos`) at notification
   arrival; slot never enters the tick.
2. Degraded flag. An instrument's feed is marked degraded, and surfaced
   loudly, while either holds:
   - silent: the heartbeat (the newest slot `slotSubscribe` notified) has
     not changed for `staleness_threshold_slots × SLOT_TIME_MAX`, a time
     each session's watchdog counts from its own start at `connect`;
   - unserved: `contradictions ≥ UNSERVED_AFTER`. `contradictions` counts the
     subscription's interval reads that diverged at a slot newer than
     `last_slot` (Invariant 3) since the socket last delivered it a
     notification, in this session (`connect` sets it to 0).

   Nothing else moves the flag.
3. The WS is a latency hint, never truth. The REST reads
   (`get_account_info`, `data_slice = (0, INSTR_SNAPSHOT_LEN)`) are a
   subscription's first and the interval's:
   - First read: when the subscription's drain starts, in a task of its
     own. Emitted as the quote iff its slot is newer than `last_slot` and
     its book is two-sided; a newer slot becomes `last_slot` either way.
   - Interval read: every subscription each `reconcile_interval_secs`, from
     one interval after `connect`. A two-sided REST top of book whose
     level-0 bid/ask `px` pair equals the last emitted quote's agrees (sizes
     are not compared): counted, nothing emitted. With another pair it
     diverges: counted, and emitted as the quote iff its slot is newer than
     `last_slot`, which it then becomes. With no quote emitted yet in this
     session (`connect` forgets the last quote's prices; `last_slot` stays)
     it does neither, and is emitted under the same slot rule. A one-sided
     REST book is skipped.

   A read that fails is logged and not repeated.
4. Own-transaction truth = signature polling. `logsSubscribe` never
   creates an order event by itself; every event it hints is confirmed by
   `get_signature_status` + `get_transaction` before any NT state
   transition that releases funds or a latch.
5. A sent transaction is `Pending` until `Confirmed` or expiry is proven
   per §1.6 step 7; no code path treats "not yet visible" as "not landed",
   and a node closes no unacknowledged order of this client
   (`retain_unresolved_submissions`, §2.4).
   The execution client reads at `confirmed` or `finalized` (§2.1), one
   level with the root (agave v4.4.2 `core/src/commitment_service.rs:184-205`,
   `votor/src/event_handler.rs:927-990`): the height proof is read on a
   finalized bank, and every block ≤ `last_valid_block_height` is final when
   `slot_A` is recorded. Residual assumption: the answering node, at
   processed slot ≥ `slot_A + ROOTING_MARGIN_SLOTS`, has itself rooted
   through `slot_A` (its searched read, `rpc/src/rpc.rs:1687-1750`, then
   finds a landed transaction). The slot gate is the client's:
   `getSignatureStatuses`' `minContextSlot` is refused below the minimum by
   one mainnet endpoint and ignored by another at the same agave version.
6. Every §1.4 DENIED row is synchronous, builds no transaction and emits no
   `OrderSubmitted`; its reason's leading token is an `OrderDeniedCode`;
   every §1.9 `OrderRejected` carries `due_post_only = false`; no flag or TIF
   is dropped to admit an order, MARKET's TIF excepted (§1.4); every
   `OrderRejected` reason constant (`DERIVERSE_NO_QUOTE`,
   `DERIVERSE_SUBMIT_ERROR`, `DERIVERSE_PROGRAM_ERROR`) meets the consuming
   strategy's reject-reason contract (§6).
7. Decode is offset-exact against the pinned `drv-models` commit; account
   discriminator (tag + version) is verified before any field read;
   mismatch fails loud, never a partial parse.
8. All venue ids (`order_id`, `client_id`, `seq_no`) are integer types end
   to end; none pass through `f64`.
9. Funding: no `FundingRateUpdate` is emitted until `perp_funding_rate`
   units are verified against a live perp book.
10. The keypair path and the API key path are config; the key bytes and the
    API key's value never serialize into any URL, error or debug output, nor
    into a log record this crate writes, unless the endpoint sends the API
    key back: an error and a reject reason hold the endpoint's own text (the
    body excerpt of §2.1; a JSON-RPC error's `message` and `data.logs`
    whole). Outside the crate:
    `tungstenite::handshake::client` logs the handshake request, the key
    header included, at `trace` (`drv-probe` caps that module at `debug`),
    and the HTTP client follows a redirect with the header.
11. A session-local `ClientOrderId → TxRecord` entry is inserted before
    send. On a §1.9 row marked terminal it stays, terminal and never
    re-polled, until a block-height read shows the height past its
    `last_valid_block_height`; on a row marked pruned it goes; every other
    outcome, `Pending` included, retains it. A transaction whose signature
    equals another key's entry, terminal or not, is never sent.
12. The configured wallet holds only venue capital + fee-level SOL.
13. A new order's wire quantity (`qty_to_raw(order.quantity(),
    asset_token_decs_count)`) is verified `> 0` before any instruction is
    built (§1.4 DENIED row).
14. A quantity sized from a held balance derives exclusively via
    `qty_target_from_balance` (§1.8); float-space rounding or an epsilon floor
    is disallowed.
15. No local price-band, price-step, notional-floor, or minimum-size check
    exists in the execution client or `drv-spot-order` beyond Invariant 13's wire-encoding
    guard and Invariant 14's balance-derivation guard; the venue's 130 /
    131 / 132 rejections (§1.4) and the NT RiskEngine own that policy.
16. A report method that reads the venue returns `Err` on an RPC or decode
    failure, never an empty `Vec`.
17. Every task the execution client spawns (each submit's confirm/expire
    poll, unbounded at the transport layer; the account-state interval) is
    tracked; `stop`, `disconnect` and `dispose` abort and drain them
    idempotently. An aborted poll's ledger entry is retained (Invariant 11);
    the next `connect` restarts that entry's §1.6 step-7 poll.
18. The data client's `stop`, `disconnect`, `reset` and `dispose` end its
    session: every task it spawned stops at its next wait, and its socket, or
    its connect in progress, closes. Every wait of a session task polls the
    session's end before any other event: a notification queued at the end
    is not read, and a reconcile pass stops at the read it awaits. `connect`
    opens a new subscription client and feeds every quote subscription held;
    `reset` clears them, and every per-instrument value of the
    `FeedFreshness` handle.

## 4. Constants

| Constant | Value | Source |
|---|---|---|
| `DERIVERSE` venue string | `"DERIVERSE"` | — |
| `PROGRAM_ID` (mainnet) | `DRVSpZ2YUYYKgZP8XtLhAGtT1zYSCKzeHfb4DgRnrgqD` | kit `constants.ts` |
| `PROGRAM_VERSION` (mainnet) | 1 | kit `constants.ts` `VERSION` |
| `DEVNET_PROGRAM_ID` | `CDESjex4EDBKLwx9ZPzVbjiHEHatasb5fhSJZMzNfvw2` | |
| `DEVNET_PROGRAM_VERSION` | 7 | |
| `DEFAULT_RPC_HTTP_URL` | `https://rpc-mainnet.deriverse.io` | venue-hosted, keyless |
| `DEFAULT_RPC_WS_URL` | `wss://rpc-mainnet.deriverse.io` | |
| `FALLBACK_RPC_HTTP_URL` | `https://api.mainnet-beta.solana.com` | kit-example config; an `rpc_url` value, never switched to by a client |
| `MARKET_DEPTH` | 20 | kit `constants.ts` / `types.rs` |
| `DF` (price decimal factor) | 1_000_000_000 | kit `constants.ts` |
| `INSTR_HEADER_LEN` | 1064 bytes | kit `structure_models.ts` |
| `INSTR_SNAPSHOT_LEN` | 2344 bytes (`INSTR_HEADER_LEN + 4·MARKET_DEPTH·16`) | derived |
| Fees | per-instrument, governable: `spot_fee_rate` × `FEE_RATE_STEP`, `ZERO_FEES`/`FIXED_FEES` mask flags | `state/instrument.rs`, `constants.rs` |
| `compute_unit_limit` default | 400_000 | adapter default |
| `signature_poll_interval_ms` default | 500 ms | adapter default |
| `ROOTING_MARGIN_SLOTS` | 512 slots (about 110 s at the 214 ms slot measured 2026-11-30; a node's root trails its tip by 1 to 2 slots) | expiry proof slot gate (§1.6 step 7, Invariant 5) |
| `RECONNECT_DELAY_MIN`, `RECONNECT_DELAY_MAX` | 250 ms, 10 s | websocket reconnect delay (§2.1) |
| `CONNECT_TIMEOUT` | 10 s | one websocket connect: TCP, TLS and the upgrade (§2.1) |
| `RATE_LIMIT_ATTEMPTS` | 3 | sends of a read answered HTTP 429 (§2.1) |
| `RETRY_AFTER_DEFAULT`, `RETRY_AFTER_MAX` | 1 s, 5 s | wait before a read's retry (§2.1) |
| `BODY_EXCERPT_CHARS` | 200 | HTTP error body carried into an error or a reject reason (§2.1) |
| `ACCOUNT_DATA_MAX` | 10 485 760 bytes (10 MiB) | the data a Solana account holds at the most, `MAX_PERMITTED_DATA_LENGTH` of `solana-system-interface` (§2.1) |
| `reconcile_interval_secs` default | 30 s | adapter default |
| `staleness_threshold_slots` default | 50 slots (silent after 30 s) | adapter default |
| `SLOT_TIME_MAX` | 600 ms | ceiling of mainnet's mean time per block (Invariant 2's silence, the expiry-proof bound) |
| `UNSERVED_AFTER` | 2 | `contradictions` at which a subscription is unserved (Invariant 2) |
| `market_slippage_bps` default | 50 bps | adapter default |
| `ACCOUNT_STATE_INTERVAL_SECS` | 30 s | adapter default (§1.8) |
| expiry-proof bound: a blockhash read to its transaction's `Expired` outcome | `(151 + ROOTING_MARGIN_SLOTS)·t_block + signature_poll_interval_ms`, `t_block` ≤ `SLOT_TIME_MAX`: `≤ 398 300 ms` at the default `signature_poll_interval_ms` | 151 = blocks from `getLatestBlockhash` to `blockHeight > last_valid_block_height` (Solana `MAX_PROCESSING_AGE` = 150) |

Non-bps cost surface (tracked, not modeled in fees): account rent, seat
purchase, priority fees, crank CU.

## 5. Acceptance

The repository's tests: `tests/` and the unit tests under `src/`, run with
`cargo test --locked`. The two live probes (`tests/live_probe.rs`) are
`#[ignore]`d.

## 6. Delegated

| Rule | Owner | This adapter | Change there |
|---|---|---|---|
| `FundingRateUpdate.rate` unit, per producer | the consuming strategy's rate conversion (outside this repository) | `rate` = the signed per-1H decimal fraction, `interval = None` | a `"DERIVERSE"` case in its ×1e4 group |
| reject-reason contract | the consuming strategy's reject classification (outside this repository) | an `OrderDenied` reason is an `OrderDeniedReason` code; an `OrderRejected` reason opens with one of Invariant 6's three constants, or is a send error's reason (§1.6) | a test there: each of the three constants classifies as terminal |
| reduce-only closes | the consuming system's execution contract (outside this repository) | `reduce_only = true` ⇒ `OrderDenied(UNSUPPORTED_REDUCE_ONLY)` (§1.4) | none this cycle (§7) |

## 7. Scope

In (this cycle):

- M1a: `rpc/`, `decode/`, `tx/`, data client, `setup` bin.
- M1c: spot execution client, IOC-only (§1.4), spot account-state reads.
- M1b: perp execution client, account-state reads, Python bindings,
  packaging.
- M2: reject taxonomy, `flatten` bin.

Out (this cycle):

- Venue questions carried open: `MakerOnly` via `NewPerpOrder`; the band
  reference (mid vs EMA) and its perp applicability.
- L2 depth beyond TOB in NT (the ladders are decoded; only `QuoteTick`
  is emitted).
- RB-tree book reconstruction; candles; LP/launchpad/swap/Kamino surfaces;
  liquidation (`PerpForcedClose`) as an action; seat resale strategy.
- Resting spot orders (GTC, post_only as `MakerOnly`, maker fills, the spot
  open-order decode, `SpotMassCancel`) and `modify_order` as one tag-88
  `SpotQuotesReplaceV2` quote with `BailOnOrderNotFound` → `OrderUpdated`
  (new venue id).
- Wiring into a consuming strategy; the reduce-only conflict: §6.
