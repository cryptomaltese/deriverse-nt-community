# Deriverse Nautilus Trader adapter — design spec

2026-08-07. Repo: `cryptomaltese/deriverse-nt-community` (package
`deriverse-nt`, lib `deriverse_nt`).
Venue sources cited below live in the research clone set (`deriverse/kit`,
`deriverse/kit-example`, `deriverse/drv-smart-contract-common`). Line
citations hold at kit 1.0.76 = `5f17de8`, drv-models v0.2.84 = `97982ab`,
NT `nautilus-*` 0.69.0 (`v2.0.0rc10`).

---

## 1. Model

### 1.1 Venue

Deriverse is a fully on-chain CLOB on Solana. There is no gateway, no venue
REST API, and no venue WebSocket:

- Market data = Solana RPC `accountSubscribe` on program accounts.
- Every order/cancel = a signed Solana v0 transaction to the venue program.
- Fills/events = Solana transaction logs (`Program data: <base64>` lines).

### 1.2 Byte source of truth

Byte source of truth: `drv-models`, crate `crates/models` of
`https://github.com/deriverse/drv-smart-contract-common`, at the commit of
release tag v0.2.84. All account/log/instruction structs below are its
`#[repr(C)]` `bytemuck::Pod` types.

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
| `perp_funding_rate` | `f64` | current funding rate (§1.7) |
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
region is the whole account, `INSTR_SNAPSHOT_LEN` bytes.

Scaling (kit `constants.ts`): prices divide by `DF`;
quantities divide by `10^asset_token_decs_count`; crncy amounts by
`10^crncy_token_decs_count`.

QuoteTick mapping, from the spot ladders (`k` = 0, 1): `bid =
ladder[0][0].px`, `bid_size = ladder[0][0].qty`, `ask` and `ask_size` from
`ladder[1][0]`, `ts_event` per Invariant 1, `ts_init` local. The header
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
`buildSpotMassCancelInstruction`, `buildSpotQuotesReplaceInstruction`,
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
| SpotMassCancel | 15 | 13 | `SpotMassCancelData { tag, instr_id }`: every order of the client on the instrument, both sides |
| SpotQuotesReplace | 34 | 14 | `SpotQuotesReplaceData { tag, bump, order_type, bail_on_order_not_found, mask: QuoteMask, padding_u16, instr_id, padding_u32 }` + 1–12 `QuoteOrder { new_price, new_qty, old_id }`, in quote order; `mask = n \| Σᵢ sideᵢ << (4 + i)`, `n` the number of quotes, `sideᵢ` quote `i`'s side (1 = ask); sent with `bump = 0`, `bail_on_order_not_found = 1` and `NewSpotOrder`'s accounts |
| SpotQuotesReplaceV2 | 88 | 14 | `SpotQuotesReplaceDataV2 { tag, bump, order_type, config: QuotesConfig, quotes_sides: QuoteSides, instr_id, quotes_amount, padding_u8, padding_u16, price_tick, qty_tick }` + 1–32 `QuoteOrderPacked { price: u32, qty: u32 }`, in quote order; quote `i`'s price `= price · price_tick`, quantity `= qty · qty_tick`; `quotes_sides` bit `i` = quote `i`'s side (1 = ask); `config` bit 0 `MassCancel`, bit 1 `BailOnOrderNotFound`; without `MassCancel`, one `old_id: i64` per quote follows the quotes, in quote order, 0 for none; none follows a `MassCancel` instruction's; sent with `bump = 0`, `order_type = 3`, `config = MassCancel`, or 0 in a partial replace (§1.9 Mass replace), and `NewSpotOrder`'s accounts |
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
sends `edge_price = 0`.
Perp sends 0|1 (`NewPerpOrderArgsSchema`: "0 - Limit, 1 - Market").
`side: 0 = Bid, 1 = Ask`, `ioc: u8` flag,
`leverage: u8` 1–100, isolated only (0 = venue max), `edge_price` = slippage bound for
`order_type = 1`. Spot rules the program applies; its rejections surface as
the reply to a send that is simulated (a step-6 send with `skip_preflight`
false), and as the landed transaction's `err` when a send that is not
simulated carried it (a step-6 send with `skip_preflight` true, a resend;
§1.6 step 6; Invariant 15):

| Rule | Outcome |
|---|---|
| limit price inside the band, ±9.375% (`trading_limitations::MAX_DEVIATION = 10_000`) of the band reference (mid or EMA, open: §7) | else `InvalidPrice` (131) |
| sell quantity ≤ holdings; never clamped | else `InsufficientFunds` (132) |
| instr 0 quantity ≥ `50_000_000` raw (0.05 WSOL) at a `price` ≤ `50_000_000_000` raw (50 USDC), ≥ `20_000_000` raw (0.02 WSOL) at a `price` above it; not stepped | else `InvalidQuantity` (130, `errors.rs:193–201`) |
| limit price quantized to the step (kit `utils.ts:27` `getSpotPriceStep`): bids floor, asks ceil | placed at the quantized price (instr 0: bid 100.123456789 → 100.12, ask 106.9999 → 107.00) |
| an IOC (`ioc = 1`) matches at least one level | else the instruction fails `NoTradeIOC` (210, drv-errors `errors.rs:377`) |
| an order with `ioc = 0` | matches in its own transaction like any other, against resting orders and the pool; what is left rests (tag 12, §1.5) |
| an order whose matching reaches a resting order of the same client | `CrossOrder` (138, `errors.rs:225`); the instruction fails whole, what it matched before included |
| `order_type = 3` at a price that would trade | not refused: placed whole at another price, the one its tag-10 line carries (the rule that picks it is open: §7) |
| `SpotOrderCancel` of an order that does not rest on that side | `NodeWasNotFound` (175, `errors.rs:314`) |
| `SpotOrderCancel` or `SpotMassCancel` by a client with no `SpotOrders` row for the instrument (§1.8) | 212 (`errors.rs:380`) |
| `SpotQuotesReplace` with `bail_on_order_not_found = 1`, a quote's `old_id` not resting on its side | `NodeWasNotFound` (175); the instruction fails whole |
| `SpotQuotesReplace` whose new orders the client's free balance does not cover, each old order's funds freed first | `InsufficientFunds` (132); the instruction fails whole |
| `SpotQuotesReplace`, each quote | its old order goes; a new order, of a new `order_id`, is placed as a `NewSpotOrder` with `ioc = 0` and the instruction's `order_type`; its tag-10 line carries `order_type = 0` whatever the instruction's |
| `SpotQuotesReplace` whose least ask price is not above its greatest bid price | `CrossQuotesParams` (323, `errors.rs:838`); the instruction fails whole |
| `SpotQuotesReplace`, its lines | one tag-13 line per quote, in quote order; then one group per quote: its tag-10 line; when it trades, its tag-11 lines and one tag-15 line after the last of them; a tag-12 line when some of it rests |
| `SpotQuotesReplaceV2` with `MassCancel` | what `SpotMassCancel` takes off goes; then each quote is placed as a `SpotQuotesReplace` quote's new order |
| `SpotQuotesReplaceV2` with `MassCancel` whose new orders the free balance does not cover, the orders it takes off freed first; whose least ask price is not above its greatest bid price; with a quote below the minimum quantity | 132, 323, 130; the instruction fails whole |
| `SpotQuotesReplaceV2` with `MassCancel`, its lines | one tag-16 line; one tag-17 line per order taken off; then one group per quote, as `SpotQuotesReplace`'s |
| `SpotQuotesReplaceV2` with `config = 0` | each order an `old_id` names goes, one that does not rest is skipped; then each quote is placed as a `SpotQuotesReplace` quote's new order; every other order stays |
| `SpotQuotesReplaceV2` with `config = 0`, its lines | one tag-13 line per order taken off, in quote order; then one group per quote, as `SpotQuotesReplace`'s |

Quantities are `CappedI64`; scaling splits per instruction:
order `amount`/`qty` fields scale by `10^asset_token_decs_count` (kit
`spot-instructions.ts:142`, `perp-instructions.ts:346`);
`PerpDeposit`/`PerpWithdraw` amounts scale by `10^crncy_token_decs_count`
(`perp-instructions.ts:237`); spot
`Deposit.amount` scales by the deposited
token's registry decimals keyed by `token_id` (`10^decs` via `tokenDec`,
kit `instructions.ts:92,133`).

NT order mapping (spot). An order of a `submit_order_list` that is no mass
replace (§1.9) is DENIED by that row, before any other; an order of a mass
replace, by §1.9's deny rows; any other order is DENIED by the first
DENIED row it meets, in row order (Invariant 6); the reason is the rendered
`OrderDeniedReason` (NT `model/src/events/order/denied_reason.rs`).

| NT order | Venue encoding |
|---|---|
| client not connected | DENIED `SUBMIT_FAILED: not connected` |
| the cache holds the order's instrument as anything but a `CurrencyPair` | DENIED `VALIDATION_FAILED: not a spot instrument` |
| instrument outside the directory | DENIED `INSTRUMENT_NOT_FOUND: <instrument id>` |
| `post_only = true` on anything but `LIMIT` + `GTC` | DENIED `UNSUPPORTED_POST_ONLY` |
| `reduce_only = true` | DENIED `UNSUPPORTED_REDUCE_ONLY` |
| `quote_quantity` | DENIED `UNSUPPORTED_QUOTE_QUANTITY` |
| `LIMIT` + `GTC` | `ioc = 0`, `price` = order price, `order_type = 3` iff `post_only`, else 0 |
| `LIMIT` + `IOC` | `order_type = 0`, `ioc = 1`, `price` = order price |
| `MARKET` + `IOC` or `GTC` | `order_type = 0`, `ioc = 1`, `price = P_mkt` |
| `LIMIT` or `MARKET` + any other TIF | DENIED `UNSUPPORTED_TIME_IN_FORCE: <TIF>` |
| any other order type | DENIED `UNSUPPORTED_ORDER_TYPE: <type>` |
| an encodable order whose wire quantity ≤ 0 (Invariant 13) | DENIED `VALIDATION_FAILED: quantity rounds to zero at the asset token's decimals` |
| each order of a `submit_order_list` that is no mass replace (§1.9) | DENIED `UNSUPPORTED_ORDER_LIST: one order per transaction` |

`P_mkt`, integer arithmetic over the spot level-0 `bid`/`ask` `px` of a
`get_account_info(instr, data_slice = (0, INSTR_SNAPSHOT_LEN))` read made for this
submit, `b = market_slippage_bps`: buy `⌈ask·(10 000 + b) / 10 000⌉`, sell
`⌊bid·(10 000 − b) / 10 000⌋`; no two-sided book, or a bound past `i64`, ⇒
§1.9 pre-send row. A LIMIT's wire `price` is the order's `Price` in raw `DF`
units, by integer arithmetic.

NT modify mapping (spot). A `ModifyOrder` is one quote of the entry `E` it
names (§1.9 Table, the entry lookup); a `BatchModifyOrders` is one quote per
member, in member order. The instruction's `order_type` is 3 when every
member's cached order is post-only, else 0; its `instr_id` the members'.

| Quote field | Value |
|---|---|
| side | `E.side` |
| `new_price` | the command's `price` in raw `DF` units, by integer arithmetic; else `E.price` |
| `new_qty` | `qty_to_raw(quantity, asset_token_decs_count) − (E.quantity − E.remaining)`; else `E.remaining` |
| `old_id` | `E`'s `order_id` |

### 1.5 Transaction logs (the fill path)

A log line with prefix `Program data: ` that the venue program emitted
carries one base64-encoded tag-prefixed `Pod` report
(`crates/models/src/log.rs`; reference decoder
`kit/src/engine/logs-decoder.ts`). The venue program emitted a line iff the
innermost `Program <id> invoke [<depth>]` line open before it names
`program_id` (§2.5), an invocation being open until its `Program <id>
success` or `Program <id> failed` line.

A transaction's lines are its log lines before its first `Log truncated`
line, its cut, and all of them when it has none; a line at or after the cut is
no report. A transaction is whole when it has no cut, or when, before its
cut, as many invocations of `program_id` open and close as it has venue
instructions (§2.1); `unclosed` = its venue
instructions minus those invocations, unknown when the instructions are not
counted.

Tags the adapter decodes (`log.rs` tag module):

| Tag | Report struct | Adapter use |
|---|---|---|
| 10 `SPOT_PLACE_ORDER` | `SpotPlaceOrderReport { tag, ioc, side, order_type, client_id, order_id, qty, price, instr_id, time, seq_no }` | `P`, §1.9 |
| 11 `SPOT_FILL_ORDER` | `SpotFillOrderReport { tag, side, client_id, order_id, qty, crncy, price, rebates, seq_no }`; `side`, `client_id`, `order_id` are the matched resting order's; a spot-pool line has `client_id = 0`, `order_id = 0`, `rebates = 0` and a price off the step | `F`, §1.9 |
| 12 `SPOT_NEW_ORDER` | `SpotNewOrderReport { tag, side, qty, crncy, seq_no }`: a remainder rests; no `order_id` | `N`, §1.9 |
| 13 `SPOT_ORDER_CANCEL` | `SpotOrderCancelReport { tag, side, client_id, instr_id, time, order_id, qty, crncy, seq_no }` | `C`, §1.9: a cancel's and a replace's take-off; `drv-spot-order cancel`: the cancel's proof |
| 14 `SPOT_ORDER_REVOKE` | `SpotOrderRevokeReport { tag, side, client_id, order_id, qty, crncy, seq_no }`: the program took a resting order off the book inside another order's matching | `C`, §1.9 |
| 15 `SPOT_FEES` | `SpotFeesReport { tag, ref_client_id, fees, ref_payment, seq_no }`, `fees` in crncy raw | commission, §1.9 |
| 16 `SPOT_PLACE_MASS_CANCEL` | `SpotPlaceMassCancelReport { tag, client_id, instr_id, time, seq_no }` | heads a mass cancel's tag-17 lines |
| 17 `SPOT_MASS_CANCEL` | `SpotMassCancelReport { tag, side, order_id, qty, crncy, seq_no }`: one per order a mass cancel took off | `C`, §1.9 |
| 31 `SWAP_ORDER` | `PlaceSwapOrderReport { …, instr_id, …, seq_no }` | heads a swap's tag-11 lines |
| 18 `PERP_PLACE_ORDER` | `PerpPlaceOrderReport { tag, ioc, side, order_type, client_id, order_id, perps, price, instr_id, leverage, time, seq_no }` | decoded, no use |
| 19 `PERP_FILL_ORDER` | `PerpFillOrderReport { tag, side, client_id, order_id, perps, crncy, price, rebates, seq_no }` | decoded, no use |
| 20 `PERP_NEW_ORDER` | `PerpNewOrderReport { tag, side, perps, crncy, seq_no }` | decoded, no use |
| 21 `PERP_ORDER_CANCEL` | `PerpOrderCancelReport { tag, side, client_id, instr_id, time, order_id, perps, crncy, seq_no }` | decoded, no use |
| 22 `PERP_ORDER_REVOKE` | `PerpOrderRevokeReport` | decoded, no use |
| 23 `PERP_FEES` | `PerpFeesReport { ref_client_id, fees, ref_payment, seq_no }` | decoded, no use |
| 24 `PERP_FUNDING` | `PerpFundingReport { client_id, instr_id, time, funding, seq_no }` | decoded, no use |
| 26 `PERP_MASS_CANCEL` | `PerpMassCancelReport` | decoded, no use |
| 28 `PERP_CHANGE_LEVERAGE` | `PerpChangeLeverageReport` | decoded, no use |

Instrument-scoped reports carry `seq_no: i64`, one sequence per instrument
shared by all clients, over the reports of transactions with `err = null`;
the header's `log_seq_no` is the last report's `seq_no` plus one. A failed
transaction's reports carry numbers the sequence gives again. The sequence
also numbers tag 48 (`KaminoChangePositionReport`, `seq_no: u32`), which the
adapter does not decode: the reports it decodes leave gaps in an
instrument's sequence. A
report without `instr_id` (tags 11, 12, 14, 15, 17) belongs to the instrument
of the nearest report before it, in its transaction, that carries one (tags
10, 13, 16, 31); with none before it, it has no instrument (§1.9).

A crossing order logs one tag-11 line per resting order or pool fill
matched.

Venue order-id binding: §1.9.
`TxRecord { signature, venue_order_id:
Option<i64>, last_valid_block_height }` (Invariant 11): `drv-spot-order`
binds `venue_order_id`; the execution client leaves it `None`.

### 1.6 Transaction pipeline

A transaction goes through, in order (reference:
`kit-example/src/lib/transactions.ts` + `solana.ts`):

1. Build the venue instruction: data bytes (§1.4) + account metas. With
   `memo_tag` set (§2.5), one SPL Memo instruction follows it: program
   `MEMO_PROGRAM_ID`, no account, data = `MEMO_TEXT`.
2. Assemble a v0 transaction message; compress with the touched
   instrument's `lut_address` table.
3. Set fee payer = the hot wallet; set lifetime from a blockhash read: a
   `getLatestBlockhash { blockhash, last_valid_block_height }` reply. A
   reply with no `context.slot` is a failed read; to the execution client
   so is one whose `last_valid_block_height` is above `context.slot +
   MAX_PROCESSING_AGE`. A read's age counts from the first send of its
   request, and is the greater of the monotonic clock's count and the wall
   clock's; while the wall clock reads earlier than at that send, the age
   is infinite. The read is one made for this transaction, except in an
   execution client whose `blockhash_refresh_ms` (§2.5) is above 0. That
   client holds `cached`, a read, from `connect` to its teardown, and
   refreshes it while connected: `connect` starts the refresh and does not
   wait for its first read, which is sent at once. Each later read is sent
   `blockhash_refresh_ms` after the read before it ended (answered or
   failed). A failed read changes nothing; the first of a run of failures
   is logged at `warn`. A read, of
   the refresh or made for a transaction, becomes `cached` unless `cached`
   is younger than `BLOCKHASH_REUSE_MAX_AGE_MS` and its `context.slot` is
   higher. A transaction is signed against `cached` when `cached` is
   younger than `BLOCKHASH_REUSE_MAX_AGE_MS` and the ledger would not
   refuse the transaction so signed (Invariant 11); else against a read
   made for it.
4. Prepend `ComputeBudget` instructions: `compute_unit_limit`,
   `compute_unit_price` (priority fee) from config.
5. ed25519-sign with the hot-wallet keypair.
6. `sendTransaction` to the send endpoint: `send_rpc_url`'s (§2.5) when it
   is set, else `rpc_url`'s; every other HTTP call goes to `rpc_url`'s, but
   those of Fallback below. With
   `skip_preflight` false: `{encoding: base64, skipPreflight: false,
   preflightCommitment: commitment}`; with it true: `{encoding: base64,
   skipPreflight: true}`.
7. Confirm by signature polling: `getSignatureStatuses([sig])`
   (`searchTransactionHistory: false`, recent-status cache), one per poll,
   until the status' `confirmationStatus` is `confirmed` or `finalized`, at
   either `commitment` (`processed` is still in flight), then
   `getTransaction` at `commitment` for its slot, logs and venue instructions
   (§2.1; its `err`: §1.9 Apply); a poll that sees such a status and whose
   `getTransaction` returns nothing (at `commitment = finalized`, every poll
   until the transaction is finalized) ends in neither failure nor
   `Expired`, loudly, and the next poll starts at its first read again.
   The polls of a signature are registered for its log notifications (§1.9
   Hint) from before its step-6 send, or from their restart at `connect`,
   until their outcome. Pace: the first poll follows the step-6 send by a
   pause of `signature_poll_interval_ms` and is at once at the restart at
   `connect`; each next one follows the poll before it by such a pause. A
   notification of the signature ends the pause it comes in at once, and the
   next pause at its start when it comes outside one (during the step-6 send
   or a poll). A poll begins by taking the
   latest notification of the signature that no earlier poll took: one
   that has a slot and an `err` that is not null, or that is full (§1.9
   Hint), is the poll's outcome, `Confirmed` (§1.9 Apply); with any other
   it begins with a notified read (§1.9 Hint),
   and a reply that holds the transaction is its outcome, as after a
   `confirmed` status. With no such notification or reply, the poll goes on
   to its status read.
   Absent confirmation, expiry is proven when `getEpochInfo` (one atomic
   response) shows `blockHeight > last_valid_block_height` — its
   `absoluteSlot` recorded as `slot_A` — and then a ledger-backed
   `getSignatureStatuses([sig], searchTransactionHistory: true)` answered
   at `context.slot ≥ slot_A + ROOTING_MARGIN_SLOTS` returns no status.
   The proof compares that read's `context.slot` with `slot_A` only.
   `Expired` has this one proof, whatever an earlier poll saw.
   `getTransaction` and the proof's searched read are answered only by an
   endpoint that serves transaction history: on any other, a `confirmed`
   transaction resolves only by a notification that is its poll's outcome,
   and an expired one does not resolve. The §4 expiry-proof
   bound is that of a transaction no poll sees `confirmed`.
   Resend: until `slot_A` is recorded, a poll whose latest answered status
   read, if any, returned no status sends the transaction's signed bytes
   again, `sendTransaction` to the send endpoint (skip_preflight = true,
   maxRetries = 0), when
   `REBROADCAST_INTERVAL_MS` or more have passed since its last send (step
   6's or the latest resend's); after a step-6 reply that leaves it
   `Pending` by `BlockhashNotFound`, the first such poll resends; after one
   that leaves it `Pending` by `NotResting`, a resend follows the reply at
   once, before the first pause. One resend
   of a transaction is unanswered at most; a poll waits for none, and no
   resend's reply enters an outcome. The poll restarted at `connect`
   (Invariant 17) holds no bytes and sends nothing.

Fallback. With a fallback endpoint in force (§2.5), a cancel or a mass cancel
(§1.9) and the polls of every transaction can go to it:

- Step 3's read made for a cancel: when `rpc_url`'s fails, the fallback
  endpoint's is made at once; when `rpc_url`'s has not ended after
  `fallback_after_ms`, the fallback endpoint's is made beside it, and the
  first of the two to succeed is the transaction's. A read of the fallback
  endpoint never becomes `cached`.
- Step 6 of a cancel goes to the send endpoint, or to the fallback endpoint
  when the transaction's blockhash read is that one's. The send fails at its
  endpoint when it has no reply after `fallback_after_ms`, when its reply
  leaves the transaction `Pending` as no reply does, and when its reply is a
  `Rejected` without `err`. A send so failed leaves the transaction `Pending`,
  and a resend through the other endpoint follows it at once. A resend that
  fails at its endpoint leaves the next one to the other.
- `rpc_url`'s is polled until the outcome. The fallback endpoint is polled
  beside it, at the same pause, from the first poll when the transaction's
  blockhash read is that one's, else once a poll of `rpc_url`'s failed or has
  had no answer for `fallback_after_ms`. The first outcome of the two is the
  transaction's. The two share `slot_A`, and step 7's latest answered status
  read is the latest of either. A notification of the signature drops the poll
  of `rpc_url`'s it comes in, which has not failed, and the next begins at
  once; the wait for the fallback endpoint runs on. The fallback endpoint's
  polls take no notification.

Every other call, the step-3 read and the sends of every other transaction
included, never goes to the fallback endpoint.

Send errors (`SubmitOutcome`), read from the send endpoint's reply to the
step-6 send. A reply of status below 500 whose JSON-RPC
`error` has `data.err` `"BlockhashNotFound"` leaves the transaction
`Pending` by `BlockhashNotFound`. Of every other reply the HTTP status is
read first. A reply with status 401, 403 or 429 is `Rejected{reason}`,
reason as below when its body carries a JSON-RPC `error`, else `HTTP
<status>: <body excerpt>` (§2.1). A reply with status ≥ 500 leaves the transaction `Pending`
(Invariant 5), whatever its body holds. Of any other reply the body is read:
a JSON-RPC `error` member is `Rejected{reason}`,
reason = the error as endpoint text (§2.1); an undecodable body, one with
neither an `error` nor a signature, and one whose signature is not the
transaction's, leave the transaction `Pending`, as no reply does. A
`Rejected` carries `err` beside its reason: the reply's
`error.data.err` as compact JSON, endpoint text (§2.1), when the body holds one. A reply to the
execution client's cancel or mass cancel (§1.9) that would be a `Rejected`
whose `err` equals `{"InstructionError":[2,{"Custom":175}]}` or the same with
212 leaves the transaction `Pending` by `NotResting` instead. NT events: §1.9.

Each `TxRecord` pins the `last_valid_block_height` its transaction was signed
against (Invariant 11).
In-flight states:
`Pending` (Invariant 5), `Confirmed(slot, logs,
err, venue_instructions)` (landed; `err` = the on-chain transaction error as
compact JSON, endpoint text (§2.1), when the program failed), `Expired` (Invariant 5).

### 1.7 Funding

Continuous premium funding: the funding-rate integral accrues
`(P_perp − P_asset) / 86 400` per second — a 24-hour funding period.
The unit of `perp_funding_rate`: Invariant 9; the emitted unit: §6.
`PerpFundingReport` (tag 24) carries a client's settled funding.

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
  the wire; balances above `2^53` raw units hard-error. The execution client
  never calls it.
- `SpotClientInfo` (`state/spots/spot_infos.rs:29–41`, 64 B): row
  `temp_id` (offset `24 + 64·temp_id`) of instrument `i`'s
  `SpotClientInfos` account (`AccountType` 12; instrument PDA, §1.4),
  one per ClientPrimary `SpotOrders` row (`asset_id_value = i`, `temp_id`;
  kit `client-queries.ts:78–93, 154–200`); `client ≠` header `id` ⇒ `Err`.
  Bid / ask order count = the high u16 of `bids_entry` / `asks_entry`
  (`client-queries.ts:182–185`).
- Order-state read of instrument `i`: one `getMultipleAccounts` at
  `commitment` of ClientPrimary and `i`'s `Instr`, `SpotClientInfos`,
  `SpotBidOrders` (`AccountType` 16), `SpotAskOrders` (17) and `SpotLines`
  (18) accounts, all at the reply's one `context.slot` `s`. It yields
  `head` = the `Instr` header's `log_seq_no` and the client's resting orders
  `R`: none with no `SpotOrders` row for `i`; else, per side, from the head
  entry (low u16 of `bids_entry` / `asks_entry`) along `cl_next`, exactly
  the entry count (high u16) of `Order`s (`state/types.rs:338`, 64 B, entry
  `e` at `24 + 64·e` of that side's orders account), each `{ order_id,
  side, remaining = qty, price = PxOrders[line].price }`, `PxOrders`
  (`state/types.rs:377`, 40 B) at `24 + 40·line` of `SpotLines`. An entry
  whose `orig_client_id ≠` the header `id` or whose `qty < 0`, an
  `order_id` the walk meets twice, an entry or a line past its account's
  end, or `NULL_ORDER` (`0xFFFF`) before the count is reached: the read is
  `Err` (Invariant 7). Entries outside the walk are not read. It also
  yields `filled`, the venue's count of the client's resting orders filled
  in full: the ClientPrimary header's `spot_filled_orders` plus `i`'s
  `SpotClientInfo` row's `filled_orders` (0 with no row), mod 2³²; none with
  no ClientPrimary account or with a `SpotOrders` row of another instrument.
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
  A read = rounds `k = 1, 2, …`, at most `ACCOUNT_STATE_ROUNDS`, each one
  `getMultipleAccounts` at `commitment` of ClientPrimary and the whole
  `SpotClientInfos` account of `i` per row `(i, temp_id) ∈ rows_{k−1}` with
  `i` inside the directory; `rows_0 = ∅`, `rows_k` = the `SpotOrders` rows
  of round `k`'s ClientPrimary. The read is the first round with `rows_k =
  rows_{k−1}`: every account it decodes is of that one reply, and its slot
  is the reply's `context.slot`; no such round ⇒ `Err`. A row outside the
  directory is skipped, one `warn`. A read with no ClientPrimary emits no
  `AccountState` and logs once at `warn`, naming the account. Read and
  emitted (`reported = true`) at connect, after
  each `Confirmed` outcome of a poll and its §1.9 events, after each other
  applied transaction with an effect (§1.9 Scan; a cancel's `no cancel
  report` rejection, §1.9 Cancel, is none), on `query_account`,
  and every `ACCOUNT_STATE_INTERVAL_SECS`; a read is emitted only at a slot ≥
  the last emitted read's slot and ≥ the highest slot of a poll's `Confirmed`
  outcome or of a transaction with such an effect. A read that fails at `connect`
  is `connect`'s `Err`: the client is not connected and has started no
  task. Any other read that fails is logged at `error`.

Instrument provider, read by each client's `connect`: one `getProgramAccounts` filtered to
the `Instr` discriminator (§1.3) → decode headers → one
`CurrencyPair` per `Instr` account, whatever its `mask`; the token registry (`state/token.rs` / kit
`TokenStateModel`) resolves `asset_token_id` / `crncy_token_id` to mint +
decimals: the registry accounts of the headers' `asset_mint` and `crncy_mint`, each at its mint's
address (kit `getTokenAccount`), read by `getMultipleAccounts`, at most 100 a call. An `Instr`
account over a token with no registry account is skipped, one `warn`; a
directory with no instrument is `connect`'s `Err`. Price precision 9, from `DF`, and
`price_increment` = `1/DF`; size precision `min(asset_token_decs_count, 9)`
and `size_increment` = one unit of it; no quantity, notional or price limit
is set. Symbol grammar: `Symbol` =
`{ASSET}-{CRNCY}` (mainnet instr_id 0 ⇒ `WSOL-USDC`); `InstrumentId` =
`{symbol}.DERIVERSE`;
tickers resolve via a curated mint→ticker table (WSOL, USDC, USDT, cbBTC),
else `MINT` + the mint's first four base58 characters; the directory drops
every instrument whose `InstrumentId` another instrument also builds, one
warning per drop naming both instruments and their mints; a ticker with an
NT built-in `Currency` uses it (USDC and USDT), any other registers at
`min(decimals, 9)` (WSOL: 9, cbBTC: 8); a code registered once keeps that
precision for every token that resolves to it.

Directory source: a config's `rpc_url`, `api_key_path`, `commitment`, `program_id` and
`program_version`. A `connect` takes, without a read, the directory of the process's last read
of an equal source when that read started less than `DIRECTORY_SHARE` before, else reads. A
`connect` that comes during a read of an equal source waits for its end first. A read that
fails is its own `connect`'s `Err` and is no last read. A client given its RPC client
(`with_rpc`) reads at each `connect`, and its reads serve no other.

### 1.9 Spot order events

`c` = the ClientPrimary `id`, unknown until an account-state read (§1.8) has
seen the account; while it is unknown no `client_id` equals it, and nothing
below reads a line by `client_id = c`. `VenueOrderId` =
`{instr_id}-{order_id}`.
`ts_event` of every event below and of every §1.8 `AccountState` = wall-clock
time (`UnixNanos`) at which the response resolving it arrives, or at which
its poll or the hint takes the log notification resolving it; for a pre-send
failure, the failure's time; for a transaction applied at a later hand-over
of a take-off wait (Apply), that hand-over's time. Prices and quantities of
an event come from the logs, never the NT order, an entry's `quantity`
(Read) and a cached order's report (below) apart.

**Table.** The client holds its resting orders, `(instr_id, order_id) →
{ side, price, quantity, remaining }` in raw units, `quantity` being its
order's whole quantity across its venue orders (Apply), and per instrument
`base = (slot, head)`: the last settled order-state read (§1.8), else the one
Apply's first row gives, whether it is marked (Settle), and its journal:
each movement of its entries by an applied report, in the order applied,
as the report's `seq_no`, the order, and what the report did to its entry
(made it, took `qty` off its `remaining`, or took it off). A read settled
(Settle, Re-base) drops the movements of `seq_no <` its head; a `connect`
that takes a read as the table drops all of them. An open placement of an
instrument is a submit, a replace or a mass replace entry of the ledger on it that a poll
can still resolve: neither terminal, nor retained on the anomaly row, nor
left unpolled at `connect` (Invariant 17); an open replace of an order, an
open placement that is a replace with the order among its members. An
order-state pass (Read) that finds an instrument with no entry, no
`SpotOrders` row in the ClientPrimary the client last read and no open
placement drops its `base`, its unsettled read and its journal, and
unmarks it. For an instrument with no `base` the scan applies nothing
and no line is below its head. An entry's
order, whose `ClientOrderId` its events carry, is the first of: the order
of the submit, of the replace member, or of the mass replace, whose `P` carried the entry's
`order_id`, whichever made the entry, Apply or a re-base for a placement
retained on the anomaly row; the order the node registered under the entry's `VenueOrderId`
(`register_external_order`, §2.4); the cache's order under that
`VenueOrderId` at the client's last read of the cache. The cache is read on
the node's thread only, at `connect` and in each command and report method
(§2.4): its open orders of the venue, and its order under each entry's
`VenueOrderId` (at `connect`, under each order's the reads hold). A task
takes the last read. A line that names an entry with no
order moves the table like any other (Invariant 20); in place of its event
the entry's `OrderStatusReport` (below) is sent, as the line leaves the
entry. The node books its fill as it does a re-base's (a node that holds
no order under that `VenueOrderId`: §2.4 `register_external_order`; one that
filters unclaimed external orders: §7). Any other event for an entry with no
order is not emitted, one `error`. The entry a command names (the entry
lookup): the one its venue order id names; else the one the venue order id
of the cached order of its client order id names; else the one whose order
is its client order id; else none.

**Submit.** Each submit transaction carries exactly one `NewSpotOrder`. A
`SubmitOrder` whose order is absent from the cache or closed is logged and
emits nothing; every other submit emits a §1.4 DENIED row's `OrderDenied`
and nothing else, or `OrderSubmitted` and then one row below, but for a
submit whose task is aborted before its ledger entry (below), or whose
retained entry a `connect` leaves unpolled (Invariant 17); `OrderRejected`
per Invariant 6. A submit whose task the session's end (Invariant 17) aborts
before its ledger entry is inserted, which follows the MARKET book read and
the blockhash read, has emitted `OrderSubmitted`, has sent nothing and emits
nothing after it, at the next `connect` neither: its order stays in flight.

| Outcome | NT events | Ledger (Inv 11) |
|---|---|---|
| pre-send failure: MARKET with no two-sided book or a bound past `i64`; a LIMIT price that is no multiple of `1/DF` or is past `i64` in raw units, a MARKET book read that fails (an error reply, no account, a failed decode), a blockhash or build error, a signature equal to another entry's or a `last_valid_block_height` below the ledger's block height (Inv 11) | `OrderRejected(DERIVERSE_NO_QUOTE)` for the first; `OrderRejected(DERIVERSE_SUBMIT_ERROR: <e>)` for the others; nothing sent | none |
| `Rejected` or `Confirmed` whose `err` equals `{"InstructionError":[2,{"Custom":210}]}`: `NoTradeIOC` (§1.4) from the spot instruction, at index 2 of its transaction | `OrderCanceled` (no venue order id) | terminal |
| any other `Rejected{reason}` (§1.6) | `OrderRejected(reason)` | terminal |
| `Expired` (§1.6 step 7) | `OrderCanceled` (no venue order id) | pruned |
| any other `Confirmed{err: Some(e)}` | `OrderRejected(DERIVERSE_PROGRAM_ERROR: <e>)`, `<e>` as endpoint text (§2.1) | terminal |
| `Confirmed{err: None}` | the transaction is applied (below) | terminal; retained on the anomaly row |
| transport failure (§1.6) | none until a row above | retained |

**Cancel.** `cancel_order` reads the entry the command names (Table). None:
`OrderCancelDenied(DERIVERSE_NOT_RESTING)`, with the command's venue order
id, else the cached order's, nothing sent. Else the entry's
cancel, whose transaction carries `SpotOrderCancel { side, instr_id,
order_id }` and goes through §1.6; every `OrderCancelRejected` and
`OrderCancelDenied` carries `causation_id` = the command's id:

| Outcome | NT events | Ledger |
|---|---|---|
| client not connected | `OrderCancelDenied(DERIVERSE_SUBMIT_ERROR: not connected)` (Invariant 6); nothing built or sent | none |
| pre-send failure: a blockhash or build error, a signature equal to another entry's or a `last_valid_block_height` below the ledger's block height (Inv 11) | `OrderCancelRejected(DERIVERSE_SUBMIT_ERROR: <e>)`; nothing sent | none |
| `Confirmed{err: None}` | the transaction is applied (below), after its take-off wait: a tag-13 line that names the order is its cancel (Apply, the fifth row and the exception); with no such line in a whole transaction, `OrderCancelRejected(DERIVERSE_PROGRAM_ERROR: no cancel report)`, but for a target that a replace of the ledger names as a member's old order while that replace is not terminal or its transaction is applied; in one not whole, or with null logs: nothing, error logged | terminal; retained when not whole or null |
| `Confirmed` whose `err` equals `{"InstructionError":[2,{"Custom":175}]}` or the same with 212 (§1.4) | `OrderCancelRejected(DERIVERSE_NOT_RESTING)`; the entry stays (Invariant 20): the settling read decides (below) | terminal |
| any other `Rejected{reason}` | `OrderCancelRejected(reason)` | terminal |
| any other `Confirmed{err: Some(e)}` | `OrderCancelRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal |
| `Expired` | `OrderCancelRejected(DERIVERSE_EXPIRED)` | pruned |
| transport failure | none until a row above | retained |

`cancel_all_orders` targets the entries of the command's instrument, of its
side when it names one. No such entry: nothing. With a side: one
`cancel_order` per entry. With none: one mass cancel, whose transaction
carries `SpotMassCancel { instr_id }` and whose rows are the cancel's, read
per targeted entry: each entry in the order's place, a tag-17 line in the
tag-13 line's. `batch_cancel_orders`: one `cancel_order` per member.

**Replace.** `modify_order` and `batch_modify_orders` are one replace per
command: one transaction carrying one `SpotQuotesReplace` (§1.4, the NT
modify mapping), through §1.6. Its ledger entry holds the command's id, the
instrument, and per member, in quote order, its `ModifyOrder`'s id, its
order and its entry's key. Every `OrderModifyDenied` and
`OrderModifyRejected` of a member carries `causation_id` = its
`ModifyOrder`'s id and `venue_order_id` = its entry's, else the command's.
The deny rows are read in this order; a command they deny is neither built
nor sent. Rows 1 and 2, row 2's conditions in the order listed: the first
met denies every member with its reason.
Rows 3 to 7: a member's reason is the first of them its own condition
meets; when a member meets one, every member that meets none is denied
`DERIVERSE_NO_MODIFY: another member was denied`, and row 8 is not read.
Row 8, met, denies every member with its reason:

| # | Condition | Of | Reason |
|---|---|---|---|
| 1 | client not connected | batch | `DERIVERSE_SUBMIT_ERROR: not connected` |
| 2 | members' commands or entries on two instruments; more than `MAX_QUOTE_ORDERS` (drv-models: 12) members; two members naming one entry | batch | `DERIVERSE_NO_MODIFY: members on two instruments`, `…: more than 12 members`, `…: two members naming one entry` |
| 3 | `trigger_price` | member | `DERIVERSE_NO_MODIFY: trigger price` |
| 4 | no entry, or its order absent from the cache or closed | member | `DERIVERSE_NOT_RESTING` |
| 5 | its entry's instrument outside the directory | member | `DERIVERSE_NO_MODIFY: instrument outside the directory` |
| 6 | the order has an open replace (Table), or its entry is reserved, or the entry's instrument has an open placement that is a mass replace (Table), or is reserved (Mass replace) | member | `DERIVERSE_MODIFY_IN_FLIGHT` |
| 7 | `new_qty ≤ 0` | member | `DERIVERSE_NO_MODIFY: quantity at or below the filled quantity` |
| 8 | post-only and not post-only members | batch | `DERIVERSE_NO_MODIFY: one order type per replace` |

A command the deny rows admit reserves its members' entries. The entry
lookup, the deny rows and the reservation are one step over one state of
the table, the ledger, the reserved entries and the reserved instruments. A
reservation ends at the
replace's ledger insert, whether the ledger takes the entry or refuses it,
and when the replace's task ends before that insert.

| Outcome | NT events, per member | Ledger |
|---|---|---|
| pre-send failure: a price that is no multiple of `1/DF` or is past `i64` in raw units, a blockhash or build error, a signature equal to another entry's or a `last_valid_block_height` below the ledger's block height (Inv 11) | `OrderModifyRejected(DERIVERSE_SUBMIT_ERROR: <e>)`; nothing sent | none |
| task aborted by the session's end (Invariant 17) before its ledger entry | none | none |
| `Confirmed{err: None}` | the transaction is applied (below), after its take-off wait | terminal; retained on the anomaly row |
| `Rejected` or `Confirmed` whose `err` equals `{"InstructionError":[2,{"Custom":175}]}` or the same with 212 | `OrderModifyRejected(DERIVERSE_NOT_RESTING)` | terminal |
| any other `Rejected{reason}` | `OrderModifyRejected(reason)` | terminal |
| any other `Confirmed{err: Some(e)}` | `OrderModifyRejected(DERIVERSE_PROGRAM_ERROR: <e>)` | terminal |
| `Expired` | `OrderModifyRejected(DERIVERSE_EXPIRED)` | pruned |
| transport failure | none until a row above | retained |

A node's in-flight check rejects a modify it holds unacknowledged,
`OrderModifyRejected(INFLIGHT_TIMEOUT)`, restoring the order's status
(Invariant 5); the replace's outcome after it applies all the same.

**Mass replace.** A `submit_order_list` whose `params` hold
`deriverse_mass_replace` = JSON `true` is one mass replace: one transaction
carrying one `SpotQuotesReplaceV2` (§1.4, `spot_mass_replace_ix`, or
`spot_partial_replace_ix` when `params` hold `deriverse_take_off`) through
§1.6, of one quote per order in quote order (side 0 first, each side in list
order): the order's side, wire price (§1.4) and wire quantity (Invariant 13).
Its ledger entry holds the command's id, the instrument and the orders in
quote order. The deny rows are read in this order; a list they deny is neither
built nor sent, and each of its orders gets `OrderDenied` (Invariant 6). Rows
1, 2 and 5 to 8, row 2's conditions in the order listed: the first met denies
every order with its reason. Rows 3 and 4: an order's reason is the first its
own condition meets; when an order meets one, every order that meets none is
denied `UNSUPPORTED_ORDER_LIST: another order was denied`, and rows 5 to 8 are
not read:

| # | Condition | Of | Reason |
|---|---|---|---|
| 1 | client not connected | list | `SUBMIT_FAILED: not connected` |
| 2 | orders on two instruments; more than `MASS_REPLACE_MAX` orders; `deriverse_take_off` that is no array of distinct client order ids | list | `UNSUPPORTED_ORDER_LIST: orders on two instruments`, `…: more than 32 orders`, `…: deriverse_take_off is not an array of distinct client order ids` |
| 3 | a §1.4 DENIED row but the order-list row, the first in row order | order | that row's |
| 4 | not `LIMIT` + `GTC` + post-only; a `contingency_type`, or a parent order | order | `UNSUPPORTED_ORDER_LIST: not a post-only GTC limit order`, `…: contingent order` |
| 5 | a price with no wire value (§1.4), or quotes `quote_ticks` (§2.3) does not carry | list | `UNSUPPORTED_ORDER_LIST: a price or a quantity the ticks cannot carry` |
| 6 | an open placement on the instrument (Table), or the instrument or an entry of it reserved | list | `UNSUPPORTED_ORDER_LIST: a placement open on the instrument` |
| 7 | more than `MASS_REPLACE_MAX` entries on the instrument; with `deriverse_take_off`, more than that once the entries it names are gone and the list's orders rest | list | `UNSUPPORTED_ORDER_LIST: more than 32 orders resting` |
| 8 | `deriverse_take_off` names more entries of a side than the list has orders of it | list | `UNSUPPORTED_ORDER_LIST: more orders to take off than to place on a side` |

`deriverse_take_off`, an array of distinct `ClientOrderId`s, makes the mass
replace partial: the entries of the instrument that it names go, every other
order stays. A name that is no entry of the instrument takes nothing off. On
each side, the `k`-th entry named goes with the side's `k`-th quote: its
venue order id is that quote's `old_id`; every other `old_id` is 0.

A list the deny rows admit reserves its instrument and emits `OrderSubmitted`
per order, in list order; the deny rows and the reservation are one step over
one state of the table, the ledger, the reserved entries and the reserved
instruments, and the reservation ends as a replace's (Replace). Its outcomes are the Submit rows,
each row's events emitted per order, in quote order; at `Confirmed{err:
None}` the transaction is applied (Apply) after its take-off wait. The node's
risk engine checks the list against the account's free balance (NT
`risk/src/engine/mod.rs:2779–2900, 3123–3200`), which excludes what the
entries the list takes off hold.

**Apply.** Every event of a transaction landed with `err = null` comes from applying it (one landed
with an `err` has its outcome row's events): its
signature, slot, log lines, venue instructions and `err` as its feeder took
them: from a log notification, its slot, lines and `err`, and no venue
instructions; from a `getTransaction` reply (§2.1), the reply's, but the
`err` of a poll's outcome after a status read, which is that read's (§1.6
step 7). A transaction is applied once, by signature, and only with
`err = null`; an applied signature is kept while its slot is above the least
`base.slot` of the instruments with a `base` or an entry. In a submit transaction of the ledger, of order `o`, among its lines
(§1.5): `P` = the tag-10 line, `F` = the tag-11 lines after `P` (with no `P`:
every tag-11 line), `N` = a tag-12 line after `P` (with no `P`: any tag-12
line), `fees` = Σ tag-15 `fees`.

| Lines | Effect |
|---|---|
| submit of `o`, whole: `P`, `F` × k ≥ 0 each convertible by the mapping below, with k ≥ 1 a `fees` total it converts, and `N` iff `P.ioc = 0` and `P.qty − Σ F.qty > 0`, with `N.qty` equal to it | `OrderAccepted(P.order_id)`, then `OrderFilled` × k (taker). With `N`: the entry `{P.side, P.price, quantity = P.qty, remaining = N.qty}`; on an instrument with no `base`, `base = (slot − 1, N.seq_no)`, and on one whose `base` this row gave, no read having given it since, `base = (min(base.slot, slot − 1), min(base.head, N.seq_no))`; then `OrderUpdated(price = P.price)` iff `P.price ≠` the wire price sent. Without `N`: then `OrderCanceled` iff `Σ F.qty < P.qty` |
| submit of `o`, whole, with log lines: no `P`, no `F`, no `N` | `OrderCanceled` (no venue order id) |
| submit of `o`, any other logs: none (`meta.logMessages` null), not whole, an `N` the first row does not admit, no `N` where `P.ioc = 0` and `P.qty − Σ F.qty > 0`, `F` without `P`, an `F` the mapping cannot convert, or, with an `F` it converts, a `fees` total it cannot (the commission is then 0) | the anomaly row: iff `P` exists, `OrderAccepted` and one `OrderFilled` per `F` the mapping converts; no terminal event, no entry; error logged; ledger retained |
| any transaction: a tag-11 line with `client_id = c` naming an entry (instrument per §1.5), `F.side` the entry's and `F.qty ≤ remaining` | `OrderFilled` (maker); `remaining −= F.qty`; at 0 the entry goes |
| any transaction: a tag-13 or tag-14 line with `client_id = c`, or a tag-17 line under a tag-16 line with `client_id = c`, naming an entry | `OrderCanceled`; the entry goes. A line with `0 ≤ qty <` the entry's `remaining`: the entry's `OrderStatusReport` (below), CANCELED, in place of the `OrderCanceled`; with any other `qty ≠ remaining`: one `error` |
| any transaction not of the ledger, null logs | no line is read, one `error`; the settling read decides (below) |
| any transaction not of the ledger, not whole | its lines are read by the rows of any transaction; one `error` naming the cut and `unclosed`; the settling read decides (below) what the cut held |
| any transaction: a tag-11 or tag-14 line with `client_id = c` whose instrument §1.5 does not give, or a tag-11 line naming an entry that the fourth row does not admit | that line yields nothing, one `error`; the other lines are read; the settling read decides |

One line may meet the first row and the fourth (an own order matched
against an own entry, which the program refuses: §1.4). A transaction's events come in this order: the
submit's `OrderAccepted`; each line's in log order (a replace member's at its
`C_i`, `P_i`, `F_i` and `N_i`; a mass replace order's at its `P_k`, `F_k` and
`N_k`, its `OrderUpdated` or `OrderCanceled` after its group's last line), a line's taker
`OrderFilled` before its maker one; then the submit's `OrderUpdated` or
`OrderCanceled`, or the cancel's `OrderCancelRejected` of each target no
line names. The fourth and fifth rows do not read a line with
`seq_no <` its instrument's `base.head`.
A cancel or a mass cancel of the ledger is the exception: each of its
tag-13 lines, and of its tag-17 lines under a tag-16 line, whatever the
line's `seq_no`, whatever `client_id` it or its tag-16 line carries and
whether or not `c` is known, is the fifth row's of the entry it names, else
the cancel of the order the cache held open under that `VenueOrderId` at the
last cache read (Table): that order's `OrderStatusReport` (below),
CANCELED, the node booking the fills it has not; a `qty` outside `[0,` that
order's quantity`]`, or an order of another instrument than the line's: one
`error` and `OrderCanceled`. A line
that names neither gives no event and one `error`, unless its
instrument has an open placement (Table). Its `(instr_id, order_id)` is then a
held order, one `warn`. A
submit whose `P` names a held order takes it out, on the anomaly row too; on
the first row with `N`, `OrderCanceled` then follows its `OrderFilled`s in
place of the entry and of `OrderUpdated`, or, the held line's `0 ≤ qty <
N.qty`, the order's `OrderStatusReport`, CANCELED, in that
`OrderCanceled`'s place; any other `qty ≠ N.qty`: one `error`. For the
table as of a head (Settle) that row's order is an entry `{P.side, P.price,
P.qty, N.qty}` from `N.seq_no` to the held line's `seq_no`; the anomaly
row's is none. Every apply
ends by dropping the held orders of each instrument with no open placement.

In a replace of the ledger whose members' entries are `o_1…o_n`, in quote
order, among its lines: `C_i` = the tag-13 line naming `o_i`; the tag-10
lines, in log order, are the members' sorted by side (a member's side: its
`C_i`'s, else its entry's), side 0 first, each side in quote order: `P_i`;
`P_i`'s group runs to the next tag-10 line, `F_i` = its tag-11 lines, `N_i`
= a tag-12 line among them, `fees_i` = Σ its tag-15 `fees`; `carried_i` =
`o_i`'s `quantity − C_i.qty`, without `C_i` its `quantity − remaining`.

| Lines | Effect |
|---|---|
| replace, whole: each `C_i` names an entry; `n` tag-10 lines; each `P_i` with `ioc = 0` on its member's side; each `F_i` convertible by the mapping below; `N_i` iff `P_i.qty − Σ F_i.qty > 0`, with `N_i.qty` equal to it; each `fees_i` of a group with an `F_i` convertible | at `C_i`, the entry `o_i` goes: with `0 ≤ C_i.qty <` its `remaining`, its `OrderStatusReport` (below) with `remaining = C_i.qty`; with `C_i.qty` above it, one `error`. At `P_i`, the member's `OrderUpdated`. Per `F_i`, the member's taker `OrderFilled`. At `N_i`, the entry `{P_i.side, P_i.price, carried_i + P_i.qty, N_i.qty}`, its `base` as the first row's; for a held order, the submit's held arm in its place, of quantity `carried_i + P_i.qty` |
| replace, any other logs: none (no line is read), not whole, a `C_i` missing or naming no entry, a tag-10 count other than `n`, `P_i.ioc ≠ 0`, a group not on its member's side (no member's), an `N` the first row does not admit or one missing, an `F` the mapping cannot convert, or, with an `F_i` it converts, a `fees_i` it cannot | each `C_i` read as above; each member with its `P_i`, its `OrderUpdated` and one `OrderFilled` per `F_i` the mapping converts; a member without its `P_i`, no event; no entry; error logged; ledger retained |

A replace's `C_i` lines are read whatever their `seq_no` and `client_id`,
by these rows and not the fifth. A member's `OrderUpdated`:
`venue_order_id` = the `VenueOrderId` of `P_i.order_id`, `quantity =
carried_i + P_i.qty`, `price = P_i.price`, `causation_id` = its `ModifyOrder`'s id,
`reconciliation = false`.

In a mass replace of the ledger of orders `o_1…o_n`, in quote order, its
entry is terminal before its lines are read (it is then no open placement);
its tag-17 lines under its tag-16 line are a mass cancel's of the ledger and
its tag-13 lines a cancel's (the exception above); the tag-10 lines, in log order, are the orders' sorted by
side, side 0 first, each side in quote order: `P_k`, its group, `F_k`, `N_k`
and `fees_k` as a replace's.

| Lines | Effect |
|---|---|
| mass replace, whole: `n` tag-10 lines; each `P_k` with `ioc = 0` on `o_k`'s side; each group admitted by the submit's first row | per order, the submit's first row of `o_k` with `P_k`, `F_k`, `N_k`, `fees_k` and `o_k`'s wire price; for a held order, its held arm |
| mass replace, any other logs: none (no line is read), not whole, any other group | per order with its `P_k`, the submit's anomaly row; an order without its `P_k`, no event; no entry; error logged; ledger retained |

Take-off wait: a transaction that the poll of a cancel, a mass cancel, a
replace or a mass replace of the ledger, or the hint (Fill path), hands over, and whose apply
to the table at that hand-over gives a fifth-row line or a replace's `C_i`
naming an entry with `0 ≤ qty <` its `remaining`, is not applied; it is handed over again
`signature_poll_interval_ms` later, up to `HINT_ATTEMPTS` hand-overs in all,
the last applying it as it is. The scan, the hint's hand-over of a kept
transaction and a submit's poll apply at their hand-over.

**Fill path.** Three feeders hand transactions to Apply: the §1.6 step-7
poll of each ledger entry; the hint; the scan.

- Hint: the client's `logs_subscribe(program_id)` (§2.1). A notification
  is full when it has a slot, lines and no cut (§1.5). A notified read of a
  signature: `getTransaction` at once and, while it returns nothing or
  fails, again `WAKE_REREAD_MS` after each reply, `WAKE_REREADS` more times
  at the most. A notification of a signature whose polls are registered
  (§1.6 step 7), whatever it holds, goes to them. A notification
  with `err = null` that holds, among its lines (§1.5), a tag-11 or tag-14
  line with `client_id = c`, and whose signature is no ledger entry's and not
  yet applied: full, the hint hands it over; else a notified read, then
  `getTransaction` up to `HINT_ATTEMPTS − 1` more times,
  `signature_poll_interval_ms` apart, while it returns nothing or fails,
  then the hint hands over the reply when its `err` is
  null. A transaction the hint hands over is applied (Apply, the take-off
  wait) when each such line of it names an entry. Else it stays unapplied: kept, with its slot, log lines
  and venue instructions, when each such line that names no entry has an
  instrument (§1.5) with an open placement (Table); else left for the scan.
  After each submit's, replace's and mass replace's outcome but a pre-send
  failure (Submit, Replace, Mass replace) the hint hands over each kept
  transaction again. A kept transaction leaves the kept ones when it is
  applied or left for the scan. They are `HINT_KEPT_MAX` at most: one more
  takes the place of the oldest, which is left for the scan. `stop`,
  `disconnect` and `dispose` empty them.
- Read: at `connect`, after its account-state read (§1.8), then every
  `order_state_interval_secs`, an order-state read (§1.8) of each directory
  instrument that has an entry, or a `SpotOrders` row in the ClientPrimary
  the client last read. A `connect`
  with an empty table takes the read as the table, the orders of an
  instrument with an open placement (Table) left out: per order of `R`,
  `quantity` = the first that is ≥ `remaining` of the `P.qty` of the submit
  or the mass replace that placed it or `carried + P.qty` of the replace that did (Apply), and
  the quantity of the cache's order under its `VenueOrderId` at the last
  cache read (Table); else `remaining`; `base = (s, head)`,
  for an instrument whose orders are left out too, and the instrument is
  unmarked. A read Settle would drop
  is not taken as the table. A read that fails at `connect` is `connect`'s
  `Err`; any other is logged at `error` and skipped.
- Settle: a read `(s, head, R)` is settled at the next read of its
  instrument, before that one is taken, unless a pass drops it (Table); one
  still unsettled when a session ends is dropped at the next `connect`; one
  with `s ≤ base.slot` or `head <
  base.head` is dropped, one `warn`. It is compared with the table as of
  `head`: the table with every applied report of `seq_no ≥ head` undone.
  Equal, the same orders with the same `remaining`: `base = (s, head)`. Else the scan, then the comparison again; equal
  now: `base = (s, head)`. Else, when an entry would go by the re-base (its
  second bullet) and the instrument is not marked, the read is dropped, one
  `warn` naming the instrument, `s`, `head` and each such entry, and the
  instrument is marked; else the re-base. A read settled equal and a
  re-base unmark the instrument; `stop`, `disconnect` and `dispose` unmark
  every instrument. A read settled equal, or re-based with no entry gone by
  the re-base's second bullet, whose `ahead` (that bullet) `≠ 0`: one
  `info`.
- Scan of `(base.slot, s]`: one `getSignaturesForAddress` page of the
  `Instr` account, its newest `HISTORY_SCAN_MAX` entries. A page of
  `HISTORY_SCAN_MAX` entries whose oldest is at a slot > `base.slot` is not
  scanned: nothing is applied. Else each entry with `err = null`, a slot in
  the window and a signature not yet applied: `getTransaction`, then Apply,
  oldest first, a signature of the ledger as its entry's (Submit, Cancel,
  Replace);
  one applied with an effect on an order of the client's (an event of Apply,
  the report sent in its place, or a cancel line of the ledger that names no
  entry) is logged at `info` with its signature and
  slot; one that cannot be read is skipped, logged at `error`. A page that cannot
  be read applies nothing, one `error`.
- Re-base on `R` against the table as of `head`, then `base = (s, head)`;
  an entry a report of `seq_no ≥ head` made or removed stays as that report
  left it:
  - an entry whose `remaining` as of `head` differs from `R`'s, `R`'s not
    being that `remaining` less the first k ≥ 1 of the entry's fills in the
    journal at `seq_no ≥ head`, in `seq_no` order: `remaining`
    moves by the difference, and one `OrderStatusReport` of the entry
    (below) is sent: the node books a lower `remaining` as one fill at the
    order's price, with no commission; a difference that leaves `remaining
    = 0`: the entry goes with that report, `FILLED`, and the journal holds
    it gone at the `seq_no` of the last of its fills there; one that would
    leave `remaining < 0`: one `error`, the entry stays as it is. `R` is taken as
    of one moment: an `R` whose order accounts hold fills of the journal at
    `seq_no ≥ head` and a fill the client did not read moves `remaining` by
    those journal fills once more;
  - an entry `R` does not hold: it goes, but an entry that is the old
    order of a member of an open replace (Table), or that is on an
    instrument with an open mass replace, stays as it is. With `n ≥
    1` entries that go, none that so stays, and `ahead = n`, each that goes
    was filled in full: one `OrderStatusReport` of it (below) with
    `remaining = 0`, `FILLED`, which the node books as one fill of what it
    had not, at the order's price, with no commission. Else each goes with
    no event and one `error` that names it (the node's order: open, §7).
    `ahead` = `R.filled − c − e` mod 2³²: `c` the count kept at `base`, and
    `e` the entries of the instrument the journal holds gone beside a fill
    of theirs at the same `seq_no` in `[base.head, head)`; none when `R`
    has no `filled` or no count is kept at `base.head`. The count kept at
    `base = (s, head)` of a read with a `filled` is that `filled`; after a
    re-base with `k ≥ 1` entries that so stay and `0 < ahead < 2³¹`, that
    `filled` less `min(ahead, k)`. A read with no `filled` keeps none;
  - an order of `R` the table as of `head` does not hold and no movement of
    the journal names, once its
    instrument has no open placement (Table): it becomes an entry, `quantity` as
    at `connect` (Read), and one `OrderStatusReport` of it is sent.

Bound, within one session (Invariant 17): a fill of an entry in a transaction at slot `f` is an `OrderFilled`,
the report in its place (Table, Apply), or inside a re-base's report or a
replace's take-off report (Apply, at `C_i`), by the settling of the first
read at a slot ≥ `f`, or of the read after it when Settle drops that one:
`3 · order_state_interval_secs` after the endpoint serves `f` at
`commitment`, plus the order-state reads and the scan's reads, each bounded
by §2.1; of the old order
of a member of a replace open at that settling, its `C_i` read, by the
replace's apply. Outside it: a fill whose line the client does not read (at
or after a cut, §1.5; below its instrument's `base.head`, Apply; in a
transaction the scan skips, or that a page it does not scan lists) of an
entry that rests no more at those reads and that no line the client applies
takes off (Apply: the fifth row, a replace's `C_i`), which is in the
report of a re-base whose count says the entry was filled in full (Re-base,
the second bullet), else in no event or, a cancel of the ledger applied
after that re-base naming the order, in its report of the cached order
(below); and
fills whose lines the client does not read, of an entry a re-base leaves by
its first bullet's condition (their sum equal to that of the entry's first
fills in the journal past the read's head), which are in a later re-base's
report or the report of a line that takes the entry off, or, the entry
resting no more at the reads after it and no such line applied, as the fill
above. With the hint,
and every order the client's lines of it name an entry when it is handed
over, it is one notification after that slot, full, or not full and followed
by a notified read and up to `HINT_ATTEMPTS − 1` `getTransaction` reads,
`signature_poll_interval_ms` apart, one of which returns the transaction;
then `(HINT_ATTEMPTS − 1) · signature_poll_interval_ms` more
in a take-off wait (Apply); kept instead (Hint), it is the first submit, replace or
mass replace outcome after which every such order is an entry, while it stays kept.

```
OrderFilled, taker, per F of a submit or of a replace member's group:
                    venue_order_id = P's           side = P.side = 1 − F.side
                    trade_id = "{instr_id}-{F.seq_no}"
                    last_qty = F.qty / 10^asset_decs  last_px = F.price / DF
                    commission = fees / 10^crncy_decs (crncy) on the last F the mapping
                                 converts, 0 on the others
                    liquidity_side = Taker
OrderFilled, maker, per F naming an entry:
                    venue_order_id = the entry's   side = F.side
                    trade_id = "{instr_id}-{F.seq_no}-M"
                    last_qty, last_px as above
                    commission = −F.rebates / 10^crncy_decs (crncy)
                    liquidity_side = Maker
OrderStatusReport of an entry:
                    venue_order_id, client_order_id = the entry's order's (Table) or none
                    LIMIT, GTC, side, price, quantity, filled_qty = quantity − remaining
                    status = FILLED iff remaining = 0, else ACCEPTED iff
                             filled_qty = 0, else PARTIALLY_FILLED;
                             in place of a cancel line's event (Table,
                             Apply): CANCELED, with
                             filled_qty = quantity − the line's qty at
                             0 ≤ qty < remaining, else quantity − remaining;
                             of a replace's C_i that left less (Apply):
                             filled_qty = quantity − C_i.qty, FILLED at
                             C_i.qty = 0, else PARTIALLY_FILLED
OrderStatusReport of a held order (Apply):
                    as an entry's, with side, price = P's, quantity = P.qty
                    (a replace member's: its held arm's, Apply), CANCELED,
                    filled_qty = quantity − the held line's qty
OrderStatusReport of a cached order that is no entry (Apply):
                    venue_order_id, client_order_id, side, quantity = the cached
                    order's; LIMIT, GTC, no price; CANCELED,
                    filled_qty = quantity − the line's qty
```

**Fill record.** The `FillReport` of each `OrderFilled` this client has
emitted since `new`, with that event's `VenueOrderId`, `ClientOrderId`,
`trade_id`, side, `last_qty`, `last_px`, commission, `liquidity_side` and
`ts_event`; the newest `FILL_REPORTS_MAX` are kept. Every `OrderStatusReport`
the client sends (Table, Apply, Re-base) is sent as
`ExecutionReport::OrderWithFills` with the record's `FillReport`s under its
`VenueOrderId`, oldest first; with none, as `ExecutionReport::Order`. The
node books a `FillReport` whose `trade_id` its order does not hold as an
`OrderFilled` with `reconciliation = true`, skips one whose `trade_id` its
order holds, and refuses an `OrderFilled` equal in `trade_id`, side,
`last_qty` and `last_px` to one its order holds (NT
`execution/src/reconciliation/orders.rs:840–847, 923`,
`execution/src/engine/mod.rs:4124–4131`). While its clients connect, the node
handles the reports a client sent before the order events that client sent
ahead of them (NT `live/src/node/mod.rs:3537–3575`): an `OrderFilled` a
report of its order overtakes there is booked from that report's
`FillReport`. A fill the record has dropped is in no later report;
overtaken by one, it is booked twice.

## 2. Interfaces

### 2.1 `rpc/`

```rust
pub struct DeriverseRpcClient    // JSON-RPC over HTTP; implements SolanaRpc
// new(rpc_url, program_id, commitment, timeout_secs, api_key)     [§2.6]
// with_skip_preflight(bool) -> Self   [§1.6 step 6's first send; new: false;
//                                      the exec config's builders: skip_preflight]
// methods: the SolanaRpc trait

pub struct DeriverseRpcSubscriptionClient   // JSON-RPC over WS
// new(ws_url, commitment, api_key)   [one commitment: account and logs subscriptions]
// account_subscribe(pubkey)
//   -> stream of (slot, bytes)         [base64+zstd; full account per notification]
// logs_subscribe(program_id)          [mentions: [program_id]]
//   -> stream of (slot, signature, err, logs)   [slot: the notification's context.slot, none when it has none]
// slot_subscribe() -> stream of slot
```

`Commitment` = enum `processed | confirmed | finalized`; adapter default
`confirmed`. `DeriverseExecClientConfig::rpc_client()` is `Err` at
`processed`; its `subscription_client()` and the data config build at all
three.

Transaction reads: `getTransaction` asks for
`maxSupportedTransactionVersion` 1 and yields `(slot, err, logs,
venue_instructions)`; a transaction of a later version is an error reply.
`venue_instructions` = the number of the transaction's instructions whose
program is `program_id`, top-level (`transaction.message.instructions`) and
inner (`meta.innerInstructions`), each program read at its `programIdIndex`
in `accountKeys` followed by `meta.loadedAddresses` `writable` then
`readonly`; none when `meta.innerInstructions` is null or an index is past
those keys. `getSignaturesForAddress`
yields one page of `(signature, slot, err)` entries, newest first.
`getMultipleAccounts` yields its accounts at one `context.slot`.
A `getAccountInfo` reply whose `value` is `null` is an absent account, and a
`getSignatureStatuses` row that is `null` an unknown signature; a reply without
the `value` or the row is `Err`.

Account data (`decode_account_data`): `["<b64>", "base64"]` or
`["<b64>", "base64+zstd"]`, the encoding read from the reply. Data longer than
`ACCOUNT_DATA_MAX` is `Err` in both; decompression stops at
`ACCOUNT_DATA_MAX + 1` bytes of output.

A JSON-RPC `error` member that is `null` is none, in a reply of either
transport.

Rate limit: a read (every `SolanaRpc` method but `send_transaction` and
`resend_transaction`) answered
HTTP 429 waits and is sent again, `RATE_LIMIT_ATTEMPTS` sends in all; the last
429 is an error like any HTTP status ≥ 400. The wait is the reply's
`Retry-After` in whole seconds, at most `RETRY_AFTER_MAX`, and
`RETRY_AFTER_DEFAULT` when the header is absent or not a number of seconds.

Endpoint text: text the endpoint sent enters an error, a reject reason, a log
record or a returned log line with each control character, U+2028, U+2029 and each
bidirectional format character (U+061C, U+200E, U+200F, U+202A to U+202E, U+2066 to U+2069) as its escape
(`\n`, `\u{1b}`), whole when it is at most `ENDPOINT_TEXT_CHARS` characters,
else as its first `ENDPOINT_TEXT_CHARS` characters followed by
`… (<size> bytes)`, the size of the whole. It is: a JSON-RPC error's `message`
(the `error` member as JSON when it holds none), followed for a send by each
`data.logs` line on a line of its own, the whole cut as one text; a send's
`result`; each `logMessages` line of `getTransaction`; a `logsNotification`'s
signature and each of its lines; the error of a subscription bounce; a
transaction error (§1.6); the name of an account data
encoding that `decode_account_data` does not read. Body excerpt: the body of an HTTP
reply with an error status is endpoint text cut at `BODY_EXCERPT_CHARS`.

Reconnect loop: one socket at a time,
resubscribe-on-connect. A connect (TCP, TLS and the upgrade) not answered in
`CONNECT_TIMEOUT` is a failed connect. After a socket ends (a failed connect,
a close, an error, or more than 30 s without a text frame on a socket that
carries a subscription, checked at the retry tick) the next connect waits
`RECONNECT_DELAY_MIN`, doubling per socket up to `RECONNECT_DELAY_MAX`, and
`RECONNECT_DELAY_MIN` again after a socket that came up and ended
`RECONNECT_DELAY_MAX` or more after its connect began. A subscription client
runs one loop; `disconnect` ends it at its next wait, a connect or a send in
progress included, and the socket is dropped, after a close frame only when
the socket takes one at once. A
reply to a pending subscribe request that is an error or holds no subscription
id (a subscription bounce) is logged at `error` and the subscription is resent by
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
    -> Result<(f64, i64)>;                                                 // §1.8, Invariant 14
pub fn spot_orders_records(records: &[AssetRecord]) -> Vec<(u32, u32)>;   // (instr_id, temp_id) of SpotOrders rows, §1.8
pub fn spot_client_info(bytes: &[u8], expected_version: u32, instr_id: u32, temp_id: u32)
    -> Result<SpotClientInfo>;                                             // AccountType::SpotClientInfos, §1.8
pub struct RestingOrder { pub order_id: i64, pub side: u8, pub remaining: i64, pub price: i64 }
pub fn client_orders(info: &SpotClientInfo, client_id: u32, bid_orders: &[u8], ask_orders: &[u8],
                     lines: &[u8], expected_version: u32, instr_id: u32)
    -> Result<Vec<RestingOrder>>;                                          // the walk of §1.8's order-state read
```

`DeriverseLogEvent` = the tag union over the §1.5 report structs.

`expected_version` is the configured `program_version` (§2.5);
`spot_client_info` also checks `instr_id` and the row bound (Invariant 7).

### 2.3 `tx/`

```rust
pub struct TxBuilder { … }        // §1.6 steps 1–5, pure up to signing
pub struct TxSender { … }         // steps 6–7
pub fn qty_to_raw(qty: f64, decs: u32) -> i64;   // display qty -> raw wire units, rounds; Invariant 13
pub fn price_to_raw(px: f64) -> i64;             // px · DF, rounded to the nearest
// v = qty · 10^decs; Err at v ≥ 2^51; else ⌊v + min(v · 10^−12, 0.499)⌋, then
// toward zero to a multiple of max(qty_to_raw(size_step, decs), 1)
pub fn snap_qty_to_step_raw(qty: f64, size_step: f64, decs: u32) -> anyhow::Result<i64>;
pub struct QuoteArgs { pub side: u8, pub price_raw: i64, pub qty_raw: i64, pub old_id: i64 }
pub struct PackedQuote { pub side: u8, pub price_raw: i64, pub qty_raw: i64 }
pub fn quote_ticks(quotes: &[PackedQuote]) -> Option<(i64, i64)>;  // (price_tick, qty_tick)
impl TxBuilder {
    pub fn spot_quotes_replace_ix(&self, instr_id: u32, order_type: u8,
                                  quotes: &[QuoteArgs]) -> anyhow::Result<Instruction>;
    pub fn spot_mass_replace_ix(&self, instr_id: u32, quotes: &[PackedQuote])
                                -> anyhow::Result<Instruction>;
    pub fn spot_partial_replace_ix(&self, instr_id: u32, quotes: &[PackedQuote],
                                   old_ids: &[i64]) -> anyhow::Result<Instruction>;
    pub fn build_unsigned_tx(&self, venue_ixs: &[Instruction], blockhash: &str,
                             luts: &[ResolvedLut]) -> anyhow::Result<VersionedTransaction>;
}
pub enum TxOutcome {
    Confirmed { slot: u64, logs: Vec<String>, err: Option<String>,
                venue_instructions: Option<u32> },                // §1.6, §2.1
    Expired,
}
```

`build_signed_tx(...) -> anyhow::Result<VersionedTransaction>`: an `Ok`
transaction, with `memo_tag` unset, is byte-identical to `@deriverse/kit`'s for identical `(keypair, blockhash,
order)`.

`spot_quotes_replace_ix` is §1.4's `SpotQuotesReplace` of `instr_id`: one
`QuoteOrder` per quote, in order, `new_price = price_raw`, `new_qty =
qty_raw`, `old_id` as given. `Err` for no quote, more than 12, a `side` other
than 0 (bid) or 1 (ask), or an `instr_id` outside the directory.

`quote_ticks`: the greatest common divisor of the quotes' `price_raw` and
that of their `qty_raw`; `None` when either is 0 or a value's quotient by its
tick is outside `[0, 2³²)`. `spot_mass_replace_ix` is §1.4's
`SpotQuotesReplaceV2` of `instr_id`, its ticks `quote_ticks`, one
`QuoteOrderPacked { price_raw / price_tick, qty_raw / qty_tick }` per quote,
in order. `Err` for no quote, more than `MASS_REPLACE_MAX`, a `side` other
than 0 or 1, quotes `quote_ticks` does not carry, or an `instr_id` outside the
directory. `build_unsigned_tx`: the transaction `build_signed_tx` builds for
the fee payer `ctx.signer`, its signature 64 zero bytes; no key is read.

### 2.4 Clients and factories

`DeriverseDataClient` implements `DataClient`
(`nautilus_common::clients`, `#[async_trait(?Send)]`): `connect` sends one
`DataEvent::Data(Data::Instrument)` per directory instrument before any
subscription, and `request_instrument(s)` answer from that set
(`request_instrument`: exactly one instrument id, else `Err`;
`request_instruments`: all of them, `start` and `end` without effect but one
`warn`, and none in the response); required
methods + `subscribe_quotes` (per instrument of the command: accountSubscribe
on the instrument account → `QuoteTick`; an instrument outside the directory
fails alone, and the `Err` is a `SubscriptionError` listing the instruments
subscribed).
`unsubscribe_quotes` is not implemented: a quote subscription is held until
`reset` (Invariant 18), and a `subscribe_quotes` of an instrument already
held adds no drain and no `accountSubscribe`. A subscription's drain starts
at `subscribe_quotes` while connected; at `connect`: Invariant 18.
The data client's `FeedFreshness` handle holds, per instrument, `last_slot`
(Invariant 1), the last emitted quote's top prices (Invariant 3),
`contradictions` and the degraded flag (Invariant 2);
`FeedFreshness::new(0)` is `Err`.

`DeriverseExecutionClient` implements `ExecutionClient` around
`ExecutionClientCore` with `OmsType::Netting`, `AccountType::Cash`,
`base_currency = None`; `AccountId` = the
`DeriverseExecutionClientFactory::new(account_id)` argument; `TraderId` = the
`create` argument (the node's). Methods (account state: §1.8):

| Method | Behaviour |
|---|---|
| `submit_order` | §1.4 mapping, §1.9 events |
| `submit_order_list` | §1.9 Mass replace; any other list: §1.4, the `UNSUPPORTED_ORDER_LIST` row, per order |
| `modify_order`, `batch_modify_orders` | §1.9 Replace |
| `cancel_order`, `batch_cancel_orders`, `cancel_all_orders` | §1.9 Cancel |
| `register_external_order` | records the order the node registered under a `VenueOrderId` that names an entry (§1.9 Table); no event. The node calls it once it has created an external order: at its startup reconciliation (NT `live/src/node/mod.rs:1056–1075`) and for a report at run time (NT `execution/src/engine/mod.rs:1472–1525`) |
| `query_order` | no event; a `Pending` transaction's poll resolves its order (§1.6 step 7, which states the bound and what it needs of the endpoint) |
| `query_account` | a §1.8 read |
| `generate_order_status_reports` | one §1.9 `OrderStatusReport` per entry of the command's instrument (none for an instrument outside the directory), else per entry (`Err` when an entry's instrument is outside the directory); `generate_order_status_report`: the one of the entry the command names (§1.9 Table, the entry lookup), else `Ok(None)` |
| `generate_fill_reports` | the fill record (§1.9), filtered per the command |
| `generate_position_status_reports` | `Ok(vec![])` |
| `generate_mass_status` | the trait's default (`clients/execution.rs:458–468`): the three report sets above; an `Err` propagates under the default's context |
| `retain_unresolved_submissions` | `true` (Invariant 5) |
| `provides_bulk_position_coverage` | `false` |

Methods left at their `nautilus-common` 0.69.0 default
(`clients/execution.rs:135–186, 366–433`; `clients/data.rs:171, 393,
574–705`):

| Method | Default |
|---|---|
| `venue_order_ids` | `None` |
| `position_reconciliation_tolerance` | 1e-8 |
| `allows_reconciliation_overfill` | `false` |
| `requires_authoritative_fills` | `false` |
| `settles_contract_expirations` | `false` |
| `generate_order_status_report_task`, `generate_order_status_reports_task`, `generate_fill_reports_task`, `generate_position_status_reports_task` | `None` |
| `DataClient::subscribe_book_depth`, `unsubscribe_book_depth` | logged, `Ok(())` |
| `DataClient::request_*` but `request_instrument(s)`, `request_option_chain_reference_price` included | `Err` |

`query_order` and the report methods make no RPC call and build no
transaction.

Factories: `DeriverseDataClientFactory` / `DeriverseExecutionClientFactory`
implement `DataClientFactory` / `ExecutionClientFactory`
(`nautilus_common::factories`; `create` takes `CacheView`); configs implement
`ClientConfig` via `as_any`. The execution factory's
`requires_order_retention_on_command_timeout` is `true`: a node whose
`submission_recovery_policy` is not `RetainUnresolved` does not build with
this client (NT `live/src/node/builder.rs:675–693`).

### 2.5 Config

```rust
pub struct DeriverseDataClientConfig {
    pub rpc_url: Option<String>,        // default DEFAULT_RPC_HTTP_URL
    pub ws_url: Option<String>,         // default DEFAULT_RPC_WS_URL
    pub api_key_path: Option<PathBuf>,  // §2.6; None = keyless endpoint
    pub program_id: Option<String>,     // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,   // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,         // §2.1
    pub http_timeout_secs: u64,         // default 15; 0 is Err
    pub reconcile_interval_secs: u64,   // §3 REST reconcile timer; 0 is read as 1; past the clock's range is Err
    pub staleness_threshold_slots: u64, // §3 heartbeat silence; 0 is Err
}
pub struct DeriverseExecClientConfig {
    pub keypair_path: Option<PathBuf>,  // secrets dir
    pub rpc_url: Option<String>,
    pub ws_url: Option<String>,
    pub api_key_path: Option<PathBuf>,  // §2.6; None = keyless endpoint
    pub send_rpc_url: Option<String>,   // §1.6 step 6
    pub send_api_key_path: Option<PathBuf>, // §2.6; None = keyless send endpoint
    pub fallback_rpc_url: Option<String>, // §1.6 Fallback; default FALLBACK_RPC_HTTP_URL
    pub fallback_api_key_path: Option<PathBuf>, // §2.6; None = keyless fallback endpoint
    pub fallback_after_ms: u64,         // §1.6 Fallback; below FALLBACK_AFTER_MS_MIN is Err at connect
    pub skip_preflight: bool,           // §1.6 step 6; default false
    pub program_id: Option<String>,     // default PROGRAM_ID (mainnet)
    pub program_version: Option<u32>,   // default PROGRAM_VERSION (mainnet)
    pub commitment: Commitment,
    pub http_timeout_secs: u64,             // default 15; 0 is Err at connect
    pub priority_fee_microlamports: u64,    // default 1_000 (compute_unit_price)
    pub compute_unit_limit: u32,
    pub signature_poll_interval_ms: u64,    // §1.6 step 7 pause, §1.9 Hint read and take-off wait; 0 is read as 1
    pub blockhash_refresh_ms: u64,      // §1.6 step 3; 0, or BLOCKHASH_REFRESH_MS_MIN to BLOCKHASH_REUSE_MAX_AGE_MS / 2; anything else is Err
    pub market_slippage_bps: u32,       // MARKET bound P_mkt, §1.4; 10 000 or more is Err
    pub order_state_interval_secs: u64, // §1.9 Read; 0 is read as 1; past the clock's range is Err
    pub memo_tag: bool,                 // §1.6 step 1; default false
    pub leverage: Option<u8>,           // §1.4; None = venue max
}
```

Overriding `program_id` and `program_version` together selects devnet.

The fallback endpoint in force is `fallback_rpc_url`'s. There is none when
`fallback_rpc_url` is `None`, when it equals both the `rpc_url` in force and the
send endpoint's URL, and when it is `FALLBACK_RPC_HTTP_URL` and `program_id` is not
`PROGRAM_ID`; `fallback_after_ms` is then not read.

### 2.6 Credential model

RPC endpoint: `rpc_url`, `ws_url`, `send_rpc_url` and `fallback_rpc_url` carry no
credential. `rpc_url`, `send_rpc_url` and `fallback_rpc_url` are absolute `http` or `https` URLs and `ws_url`
an absolute `ws` or `wss` URL (those two in lower case), each with a host
that is not empty and no port or a `u16` port;
for any other value `endpoints()`, the config's builder of that transport
(`send_rpc_client()` for `send_rpc_url`, `fallback_rpc_client()` for
`fallback_rpc_url`) and the transport's constructor
(`DeriverseRpcClient::new`, `DeriverseRpcSubscriptionClient::new`) are
`Err`, and the error names the field and no part of the value. A transport's
constructor given an `http` or a `ws` URL logs one `warn` record naming the
field and `<host>[:<port>]`.
`api_key_path`, `send_api_key_path` and `fallback_api_key_path` each name
a file holding one API key: visible ASCII, surrounding whitespace ignored, and
not a JSON byte array (the keypair file's format); `ApiKey::load` reads it. A
config builds a transport with the key of `api_key_path` iff it sets that
transport's URL: `rpc_client()` iff `rpc_url`, `subscription_client()` iff
`ws_url`; `api_key_path` with neither URL set is `Err` from both and from
`endpoints()`.
`send_rpc_client()` builds the send endpoint's transport iff `send_rpc_url`
is set, with the key of
`send_api_key_path` iff it is set, and never with `api_key_path`'s;
`send_api_key_path` with `send_rpc_url` unset is `Err` from
`send_rpc_client()` and `endpoints()`.
`fallback_rpc_client()` builds the fallback endpoint's transport iff one is in
force (§2.5), with the key of `fallback_api_key_path` iff it is set, and with no
other; `fallback_api_key_path` with `fallback_rpc_url` `None` or
`FALLBACK_RPC_HTTP_URL` is `Err` from `fallback_rpc_client()` and
`endpoints()`. The execution client's `connect`
calls `subscription_client()`, then `rpc_client()`, then
`send_rpc_client()`, then `fallback_rpc_client()`; an `Err` of any of them is
`connect`'s. A key is
sent as the `x-api-key` header of every HTTP request and every websocket
handshake of a transport built with it, and held nowhere but the `ApiKey`
(Invariant 10).

`endpoints()` of a config is `rpc <host>[:<port>] (api key)` or
`(no api key)`, followed by `, ws …` in the same form, and in an exec config
with `send_rpc_url` set by `, send …` in the same form, `(api key)` iff
`send_api_key_path` is set, then with a fallback endpoint in force by
`, fallback …`, `(api key)` iff `fallback_api_key_path` is set: no other part of
a URL. A bin's command line is
`[<subcommand>] [--flag <value>]… [--switch]…`, read whole by
`CliArgs::parse` before any request or file write. Every bin
takes `--rpc-url <url>`, `--ws-url <url>` and `--api-key-file <path>`, and
declares its subcommands and what each value flag takes (`Takes`: non-empty
text, one of a word list, `u32`, `u64`, `i64`, a finite number).
Errors: a first argument that is not a declared subcommand, or none where the
bin declares any; `--flag=value`; a flag the bin does not take; a value flag
without a value (an argument that begins with `--` is not one), with a value
it does not take, or given twice; a switch given twice; any other argument. No error of `CliArgs::parse` echoes a flag's value or a positional
argument; a flag is named, one the bin does not take included. A check a bin
makes after it may name a value it has parsed. Each bin writes
`endpoints: <endpoints()>` to stderr before any request, and `drv-exec-live`
writes `endpoints()` in its `run` line.

`drv-spot-order replace --keypair <path> [--instr <id>] --old <id> --side
bid|ask --price <p> --qty <q> [--old2 <id> --side2 bid|ask --price2 <p>
--qty2 <q>] [--post-only] [--allow-large] [--marketable]` sends one
`SpotQuotesReplace` (§1.4) through `spot_quotes_replace_ix`: quote 0 from
`--old --side --price --qty`, then quote 1 when any of `--old2 --side2
--price2 --qty2` is given, all four of them then required; `order_type = 3`
with `--post-only`, else 0; a price is `price_to_raw(p)`, a quantity
`snap_qty_to_step_raw(q, 10^−min(decs, 9), decs)`, `decs` the asset token's
decimals, and `> 0`. Before send, it reads the instrument account once, and
ends in error when either spot ladder has no level 0; a quote is refused when
its quantity × price exceeds 6 USD without `--allow-large`, or, without
`--marketable`, when its price is less than 200 bps behind that read's level-0 price of
its own side: a bid above `bid·(10 000 − 200) / 10 000`, an ask below
`ask·(10 000 + 200) / 10 000`. It prints the signature, then the outcome:
`Confirmed` with its slot and `err`, the venue
program's `consumed <n> of <m> compute units`, with `err` one line saying the
transaction failed and none of its report lines took effect, and each tag-10,
11, 12, 13 and 15 report of the transaction's venue lines with its fields, in
log order; `Rejected` with its `err`, the compute units in the reason's
simulation logs and the reason; `Expired`. It exits non-zero on `Rejected`,
on `Expired`, on a `Confirmed` with `err`, and on a `Confirmed` with `err =
null` and none of those report lines. `place` and `cancel` refuse `--old`,
`--price`, `--old2`, `--side2`, `--price2`, `--qty2` and `--post-only` before
any request.

Dedicated hot wallet: the trading signer is the account owner. The ed25519
keypair loads from `keypair_path`. Wallet isolation is Invariant 12. Trust boundary: every Strategy the
operator loads has unconditional submit/cancel authority over this wallet;
the adapter authenticates the venue, not the Strategy.

## 3. Invariants

1. Per-instrument `last_slot` (data-client tracker, §2.4) is strictly
   monotone: a notification with `slot ≤ last_slot` is dropped, no emit.
   A notification at a newer slot sets `last_slot` whether or not it emits
   a quote (a failed decode of the account, a one-sided book, a top of book
   that is no quote, §1.3). One whose data does not decode from its
   transport encoding (§2.1) is dropped, logged, and sets nothing.
   `ts_event` = wall-clock receive time (`UnixNanos`) at notification
   arrival; slot never enters the tick.
2. Degraded flag. A watchdog pass, every 2 s from `connect`, marks an
   instrument's feed degraded, and surfaces it loudly, when either holds,
   and clears the mark when neither does:
   - silent: the heartbeat (the newest slot `slotSubscribe` notified) has
     not changed for `staleness_threshold_slots × SLOT_TIME_MAX`, a time
     each session's watchdog counts from its own start at `connect`;
   - unserved: `contradictions ≥ UNSERVED_AFTER`. `contradictions` counts the
     subscription's interval reads that diverged at a slot newer than
     `last_slot` (Invariant 3) since the socket last delivered it a
     notification, in this session (`connect` sets it to 0).

   Nothing else moves the flag but `reset` (Invariant 18).
3. The REST reads
   (`get_account_info`, `data_slice = (0, INSTR_SNAPSHOT_LEN)`) are a
   subscription's first and the interval's:
   - First read: when the subscription's drain starts, in a task of its
     own. Emitted as the quote iff its slot is newer than `last_slot`, its
     book is two-sided and its top is a quote (§1.3); a newer slot becomes
     `last_slot` either way.
   - Interval read: every subscription each `reconcile_interval_secs`, from
     one interval after `connect`. A two-sided REST top of book whose
     level-0 bid/ask `px` pair equals the last emitted quote's agrees (sizes
     are not compared): counted, nothing emitted. With another pair at a
     slot newer than `last_slot` it diverges: counted, logged at `warn` with
     its slot, `last_slot` as it stood before the test and both pairs, and
     emitted as the quote iff its top is a quote (§1.3). With another pair
     at a slot not newer it is
     dropped as a notification is (Invariant 1): logged at `warn` with its
     slot, `last_slot` as it stands after the drop and both pairs, and not
     counted as a divergence. With no quote emitted yet in this session
     (`connect` forgets the last quote's prices; `last_slot` stays) it
     does neither, and is emitted under the same rule. A one-sided
     REST book is skipped. An agreeing read and a one-sided one leave
     `last_slot` as it is; any other sets it when its slot is newer, whether
     or not it emits a quote (§1.3).

   A read that fails, or whose account does not decode, is logged, sets
   nothing and is not repeated.
4. An order's truth is the order-state read. A log notification gives an
   order event only as the outcome of the poll of its signature (§1.6 step
   7) or as a transaction the hint hands over (§1.9 Hint). With no
   notification the table settles to the order-state reads (§1.9 Settle).
5. A sent transaction is `Pending` until `Confirmed` or expiry is proven
   per §1.6 step 7; no code path treats "not yet visible" as "not landed",
   and a node closes no unacknowledged order of this client
   (`retain_unresolved_submissions`, §2.4; a modify the node times out:
   §1.9 Replace). The proof's soundness and its residual assumption:
   [`expiry-proof.md`](expiry-proof.md).
6. Every §1.4 DENIED row is synchronous, builds no transaction and emits no
   `OrderSubmitted`;
   every §1.9 `OrderRejected` carries `due_post_only = false`; no flag or TIF
   is dropped to admit an order, MARKET's TIF excepted (§1.4); every
   `OrderRejected` reason constant (`DERIVERSE_NO_QUOTE`,
   `DERIVERSE_SUBMIT_ERROR`, `DERIVERSE_PROGRAM_ERROR`) meets the consuming
   strategy's reject-reason contract (§6). A cancel or a modify refused
   synchronously, with no RPC call, is an `OrderCancelDenied` or
   `OrderModifyDenied`
   (`DERIVERSE_NOT_RESTING`, `DERIVERSE_SUBMIT_ERROR: not connected`,
   `DERIVERSE_NO_MODIFY: <detail>`, `DERIVERSE_MODIFY_IN_FLIGHT`).
7. Decode is offset-exact against the pinned `drv-models` commit; account
   discriminator (tag + version) is verified before any field read;
   mismatch fails loud, never a partial parse.
8. All venue ids (`order_id`, `client_id`, `seq_no`) are integer types end
   to end; none pass through `f64`.
9. Funding: no `FundingRateUpdate` is emitted; the unit of
   `perp_funding_rate` is unverified.
10. The keypair path and the API key paths are config; the key bytes and an
    API key's value never serialize into any URL, error or debug output, nor
    into a log record this crate writes, unless the endpoint sends the API
    key back: an error and a reject reason hold the endpoint's own text
    (endpoint text, §2.1). Outside the crate:
    the websocket library logs the handshake request, the key header
    included, at `trace` (`drv-probe` caps the handshake's log at `debug`).
    An HTTP client sends its key's header to its own URL's origin only
    (`rpc_url`'s, `send_rpc_url`'s, `fallback_rpc_url`'s): a redirect to another origin ends the
    request.
11. A client-local ledger entry, the `TxRecord` of one submit, one cancel,
    one mass cancel, one replace or one mass replace, is inserted before send (`drv-spot-order
    cancel` and `drv-spot-order replace` keep none); an order has one submit
    or mass replace entry at most, and is a member of one open replace at most. On a §1.9 row marked terminal it stays, terminal and
    never re-polled, until the ledger's block height is past its
    `last_valid_block_height`; on a row marked pruned it goes, after the
    ledger is shown its `last_valid_block_height + 1`; every other
    outcome, `Pending` included, retains it. A transaction whose signature
    equals another entry's, terminal or not, is never sent. The ledger's
    block height is the highest it was shown: at an insert the entry's
    `last_valid_block_height − MAX_PROCESSING_AGE`, and at a proven expiry
    (§1.6 step 7) that entry's `last_valid_block_height + 1`. A transaction
    whose `last_valid_block_height` is below it is never inserted; a resend
    (§1.6 step 7) is of an inserted transaction.
12. The configured wallet holds only venue capital + fee-level SOL.
13. A new order's wire quantity is `qty_to_raw(order.quantity(),
    asset_token_decs_count)` (its refusal at `≤ 0`: §1.4 DENIED row); a
    replace quote's is §1.4's `new_qty` (its refusal at `≤ 0`: §1.9 Replace).
14. A quantity sized from a held balance derives exclusively via
    `qty_target_from_balance` (§1.8); float-space rounding or an epsilon floor
    is disallowed.
15. No local price-band, price-step, notional-floor, or minimum-size check
    exists in the execution client or `drv-spot-order` beyond Invariant 13's wire-encoding
    guard, Invariant 14's balance-derivation guard and `replace`'s distance from the
    level-0 price (§2.6); the venue's 130 /
    131 / 132 rejections (§1.4) and the NT RiskEngine own that policy.
16. `generate_order_status_report(s)` is `Err` while the client is not
    connected, never an empty answer.
17. Every task the execution client spawns (each ledger entry's
    confirm/expire poll, unbounded at the transport layer; each hint's read
    and hand-over;
    the account-state and order-state intervals; the blockhash refresh) is tracked; `stop`, `disconnect` and `dispose` abort and drain them
    idempotently, and a task spawned after that, before the next `connect`,
    does not run. An aborted poll's ledger entry is retained (Invariant 11).
    The next `connect` restarts the §1.6 step-7 poll of every retained entry
    but three kinds, which stay as they are: one that a §1.9 retained row
    left on a `Confirmed` transaction; a submit entry whose order is not in
    the cache and a submit entry whose instrument is not a spot instrument
    of the new directory, each logged at `error`. It then logs one `warn`
    per order the cache holds in flight that no ledger entry names: as its
    submit, as a cancel's target, as a replace's member, or as a mass replace's order.
18. The data client's `stop`, `disconnect`, `reset` and `dispose` end its
    session: every task it spawned stops at its next wait, and its socket, or
    its connect in progress, closes. Every wait of a session task polls the
    session's end before any other event: a notification queued at the end
    is not read, a reconcile pass stops at the read it awaits, and a send the
    socket has not taken is given up. `connect`
    opens a new subscription client and feeds every quote subscription held;
    `reset` clears them, and every per-instrument value of the
    `FeedFreshness` handle.
19. The client is the one writer of its orders' fills. An `OrderFilled`
    comes from one applied report, once (§1.9 Apply). An `OrderStatusReport`
    states the table, or a cached order the table does not hold that a line
    names (§1.9 Apply), never the chain ahead of them: the node infers a fill
    only from a re-base's report, from a report sent in place of a line's
    event (§1.9 Table, Apply), whose `OrderFilled` is never emitted, from a
    replace's take-off report (§1.9 Apply), and from the reports of its
    startup reconciliation.
20. The table moves only by an applied report, by a `connect` with an empty
    table and by a re-base (§1.9); the held orders (§1.9 Apply) only by an
    apply. `stop`, `disconnect` and `dispose` keep both; a later `connect`
    keeps the held orders, and settles a table that holds an entry like any
    read (an empty table: §1.9 Read).
21. No `Program data: ` line emitted outside an invocation of the venue
    program is read as a report, in a `getTransaction` reply or in a
    `logsSubscribe` notification.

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
| `FALLBACK_RPC_HTTP_URL` | `https://api.mainnet-beta.solana.com` | `fallback_rpc_url` default (§2.5) |
| `fallback_after_ms` default | 2 000 ms | adapter default (§1.6 Fallback) |
| `FALLBACK_AFTER_MS_MIN` | 100 ms | least `fallback_after_ms` |
| `MARKET_DEPTH` | 20 | kit `constants.ts` / `constants.rs` |
| `MASS_REPLACE_MAX` | 32 | drv-models `quote_status_v2::MAX_QUOTE_ORDERS`: the orders of one mass replace, and the entries on its instrument, at the most (§1.9) |
| `DF` (price decimal factor) | 1_000_000_000 | kit `constants.ts` |
| `INSTR_HEADER_LEN` | 1064 bytes | kit `structure_models.ts` |
| `INSTR_SNAPSHOT_LEN` | 2344 bytes (`INSTR_HEADER_LEN + 4·MARKET_DEPTH·16`) | derived |
| `compute_unit_limit` default | 400_000 | adapter default |
| `signature_poll_interval_ms` default | 500 ms | adapter default |
| `blockhash_refresh_ms` default | 0 | adapter default |
| `BLOCKHASH_REFRESH_MS_MIN` | 100 ms | the least `blockhash_refresh_ms` above 0 (§2.5) |
| `BLOCKHASH_REUSE_MAX_AGE_MS` | 5 000 ms | the age below which `cached` signs a transaction (§1.6 step 3) |
| `REBROADCAST_INTERVAL_MS` | 2 000 ms | least wait from a transaction's last send to its resend, but the first resend after a step-6 reply that leaves it `Pending` by `BlockhashNotFound` or `NotResting` (§1.6 step 7), or after a cancel's step-6 send that failed at its endpoint (§1.6 Fallback) |
| `ROOTING_MARGIN_SLOTS` | 512 slots | expiry proof slot gate (§1.6 step 7, Invariant 5) |
| `RECONNECT_DELAY_MIN`, `RECONNECT_DELAY_MAX` | 250 ms, 10 s | websocket reconnect delay (§2.1) |
| `CONNECT_TIMEOUT` | 10 s | one websocket connect: TCP, TLS and the upgrade (§2.1) |
| `RATE_LIMIT_ATTEMPTS` | 3 | sends of a read answered HTTP 429 (§2.1) |
| `RETRY_AFTER_DEFAULT`, `RETRY_AFTER_MAX` | 1 s, 5 s | wait before a read's retry (§2.1) |
| `BODY_EXCERPT_CHARS` | 200 | HTTP error body carried into an error or a reject reason (§2.1) |
| `ENDPOINT_TEXT_CHARS` | 16 384 | any other endpoint text (§2.1); adapter default |
| `ACCOUNT_DATA_MAX` | 10 485 760 bytes (10 MiB) | the data a Solana account holds at the most, `MAX_PERMITTED_DATA_LENGTH` of `solana-system-interface` (§2.1) |
| `reconcile_interval_secs` default | 30 s | adapter default |
| `staleness_threshold_slots` default | 50 slots | adapter default |
| `SLOT_TIME_MAX` | 600 ms | ceiling of mainnet's mean time per block (Invariant 2's silence, the expiry-proof bound) |
| `UNSERVED_AFTER` | 2 | `contradictions` at which a subscription is unserved (Invariant 2) |
| `market_slippage_bps` default | 50 bps | adapter default |
| `ACCOUNT_STATE_INTERVAL_SECS` | 30 s | adapter default (§1.8) |
| `ACCOUNT_STATE_ROUNDS` | 3 | `getMultipleAccounts` rounds of one account-state read at the most (§1.8) |
| `order_state_interval_secs` default | 5 s | adapter default (§1.9 Read) |
| `HINT_ATTEMPTS` | 3 | a hinted signature's notified read and the `getTransaction` reads after it (§1.9 Hint); hand-overs of a transaction in a take-off wait (§1.9 Apply) |
| `WAKE_REREAD_MS` | 20 ms | pause from a reply of a notified read to its next `getTransaction` (§1.9 Hint) |
| `WAKE_REREADS` | 3 | `getTransaction` reads of a notified read after its first (§1.9 Hint) |
| `HINT_KEPT_MAX` | 64 | transactions the hint keeps (§1.9 Hint) |
| `DIRECTORY_SHARE` | 60 s | how long after its start a directory read serves other `connect`s (§1.8); adapter default |
| `HISTORY_SCAN_MAX` | 1 000 | entries of one scan: one `getSignaturesForAddress` page (§1.9 Scan) |
| `FILL_REPORTS_MAX` | 10 000 | `FillReport`s the fill record keeps (§1.9) |
| `MEMO_PROGRAM_ID` | `MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr` | SPL Memo v2 (§1.6 step 1) |
| `MEMO_TEXT` | `drv-nt/<crate version>` | the memo of a transaction built with `memo_tag` (§1.6 step 1); it names the software that built the transaction and nothing else |
| expiry-proof bound, within one session (Invariant 17): a blockhash read to its transaction's `Expired` outcome | `(151 + ROOTING_MARGIN_SLOTS)·t_block + 2·signature_poll_interval_ms`, `t_block` ≤ `SLOT_TIME_MAX` (`≤ 398 800 ms` at the default `signature_poll_interval_ms`), plus the step-6 send, bounded by `http_timeout_secs` (§2.5), and the poll's reads, each bounded by §2.1 | 151 = blocks from `getLatestBlockhash` to `blockHeight > last_valid_block_height` (Solana `MAX_PROCESSING_AGE` = 150); one poll interval before the read that records `slot_A`, one before the searched read past the margin |

## 5. Acceptance

The repository's tests: `tests/` and the unit tests under `src/`, run with
`cargo test --locked`. The two live probes (`tests/live_probe.rs`) are
`#[ignore]`d.

## 6. Delegated

| Rule | Owner | This adapter | Change there |
|---|---|---|---|
| `FundingRateUpdate.rate` unit, per producer | the consuming strategy's rate conversion (outside this repository) | `rate` = the signed per-1H decimal fraction, `interval = None` | a `"DERIVERSE"` case in its ×1e4 group |
| reject-reason contract | the consuming strategy's reject classification (outside this repository) | an `OrderDenied` reason is an `OrderDeniedReason` code; an `OrderRejected` reason opens with one of Invariant 6's three constants, or is a send error's reason (§1.6); an `OrderCancelRejected` or `OrderModifyRejected` reason is `DERIVERSE_NOT_RESTING`, `DERIVERSE_EXPIRED`, opens with `DERIVERSE_SUBMIT_ERROR` or `DERIVERSE_PROGRAM_ERROR`, or is a send error's reason; an `OrderModifyDenied` reason opens with `DERIVERSE_NO_MODIFY`, or is `DERIVERSE_NOT_RESTING`, `DERIVERSE_MODIFY_IN_FLIGHT` or `DERIVERSE_SUBMIT_ERROR: not connected` | a test there: each of the three constants classifies as terminal; `DERIVERSE_MODIFY_IN_FLIGHT` as retry after the outcome |
| reduce-only closes | the consuming system's execution contract (outside this repository) | `reduce_only = true` ⇒ `OrderDenied(UNSUPPORTED_REDUCE_ONLY)` (§1.4) | none (§7) |

## 7. Scope

In:

- The transports, the decoders and the transaction pipeline (§2.1 to §2.3).
- The data client: quotes of spot instruments.
- The spot execution client: IOC orders and resting LIMIT orders, post-only
  included, their cancel and mass cancel, their replace (`modify_order`,
  `batch_modify_orders` as `SpotQuotesReplace`) and their mass replace
  (`submit_order_list` as `SpotQuotesReplaceV2`, whole or partial) (§1.4,
  §1.9), with its account-state and order-state reads.
- The operator binaries: `drv-probe`, `drv-capture`, `drv-setup`,
  `drv-spot-order`, `drv-exec-live`.
- For perps, the instruction data of `NewPerpOrder`, `PerpOrderCancel` and
  `PerpMassCancel` (§1.4) and the decode of the perp reports (§1.5), and
  nothing that sends or reads for one.

Out:

- A perp execution client and perp account state; funding (Invariant 9);
  Python bindings; a taxonomy of reject reasons; a `flatten` binary.
- Venue questions carried open: `MakerOnly` via `NewPerpOrder`; the band
  reference (mid vs EMA) and its perp applicability; the price a spot
  `MakerOnly` order is placed at when its own would trade; when the program
  revokes a resting order (tag 14); the use of `SpotQuotesReplace`'s `bump`;
  its behaviour with `bail_on_order_not_found = 0`; the order of its place
  groups beyond two quotes of mixed sides.
- Adapter questions carried open, each with the node's outcome
  (`tests/node_resting.rs`):
  - what closes the node's order of an entry a re-base removes with no event
    (§1.9): nothing. The order stays ACCEPTED; a node whose open-order check
    runs with `open_check_open_only = false` rejects it
    (`NOT_FOUND_AT_VENUE`);
  - a line of an entry with no order under a node that filters unclaimed
    external orders (`filter_unclaimed_external_orders`): the node drops the
    report, creates no order and books no fill (§1.9 Table).
- L2 depth beyond TOB in NT.
- RB-tree book reconstruction; candles; LP/launchpad/swap/Kamino surfaces;
  liquidation (`PerpForcedClose`) as an action; seat resale strategy.
- In a replace: `old_id = 0`; `bail_on_order_not_found = 0`. In a mass replace:
  `BailOnOrderNotFound`. An `OrderUpdated` of a replace not of the ledger
  (`drv-spot-order replace`, §2.6). `submit_order_list`
  as one placement but the mass replace; a mass replace of orders that may
  trade, or admitted while a placement on its instrument is open; a perp
  replace (42).
- Wiring into a consuming strategy; the reduce-only conflict: §6.
