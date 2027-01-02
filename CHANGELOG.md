# Changelog

## Unreleased

### Added

- **A cancel gets through when the RPC endpoint is down.** When `rpc_url` or `send_rpc_url` answers a
  cancel with an error, or not at all for `fallback_after_ms` (default 2,000), the cancel goes through
  `fallback_rpc_url`. It was refused, and the order stayed on the book. The default is Solana's
  public mainnet endpoint; `None` turns it off, and `fallback_api_key_path` names the key of one of
  your own. New orders and replacements never go there. Once a read of `rpc_url` failed or stayed
  silent as long, the status of any transaction is read at both.
- **A ladder can be replaced in part.** `submit_order_list` with `deriverse_mass_replace` takes a second
  parameter, `deriverse_take_off`: the client order ids of the orders to take off. Every other order
  stays and keeps its place in the queue. It is one transaction, as without it.
  `TxBuilder::spot_partial_replace_ix` is its instruction.
- **`examples/quoter`: the steer file takes `requote_taken`**, how much of a side must be taken
  before the ladder is placed again, counted in orders from the nearest: 0 is any fill, 0.5 half
  of the nearest order, 2 the two nearest. Partial fills add up. Under it the steer file's
  `min_action_gap_ms` holds only the redraws that follow the price; the one after a fill waits
  the config's, or the steer file's when that is shorter. Without it, any fill places the ladder
  again after `min_action_gap_ms`, as before.
- **`examples/quoter`: under `requote_taken`, an order already at the right price stays** and keeps
  its place in the queue. A redraw takes off the orders that are wrong and adds what is missing, in
  one transaction. A shortfall under the venue's minimum order is left as it is, and a redraw with
  nothing to place sends nothing. It still replaces the whole ladder
  when no order can stay, when a side would take off more orders than it places, and after a refused
  list.
- **`examples/quoter`: each side of a ladder takes a `limit`**, the worst price in USD it may quote at,
  in the steer file or the `[ladder]` table: the asks never below theirs, the bids never above. While
  the market has not reached it, the side rests at its limit and nothing is sent as the market moves;
  past it, the side follows the market. An order more than 8% from the venue's mid is not placed
  until the market is nearer, and the run goes on. A list sent after a fill and before the account
  was read again is followed by one on the new balance (trigger `balance`).
- **`examples/quoter`: a `ladder` line in `events.jsonl` has `moved`, `taken`, `mark`, `orders`** (what
  stayed, was filled up, is new and was canceled), **`at_limit`**, each per side, and `too_far`. A fill
  under `requote_taken` writes a `taken` line, and a side that starts or stops waiting for a limit
  too far away a `waiting` line.

### Changed

- **`examples/quoter`: a redraw under new numbers has the trigger `numbers`** also when the market
  moved as far as `requote_steps` since the last one; it had `centre`.
- **`examples/quoter`: what a ladder takes out as crossing the touch is counted by side.** Bids that
  no longer crossed were not placed while as many asks began to.

### Fixed

- **A list sent right after an order on the same instrument is denied.** An order that was still
  waiting for its blockhash did not count as unanswered, so it could land after the list and rest
  beside it.
- **A command the session's end finds unsent is rejected.** `disconnect`, `stop` or `dispose` between
  a command and its send left the order in flight for good, with no event after `OrderSubmitted`, or
  pending its update or cancel. Each now gets its reject event, with `DERIVERSE_SUBMIT_ERROR: the
  session ended before the send`. A node that stops while an order or a list is unsent still returns
  an error that names the order, because NautilusTrader looks for unanswered orders before it
  disconnects its clients.
- **A reply that carries `"error": null` beside its `result` is a success.** It was read as an
  error: a send so answered was rejected (`OrderRejected`, `OrderCancelRejected` or
  `OrderModifyRejected`) although its transaction could land, a read failed, and a subscription
  counted as refused. JSON-RPC 2.0 gives a success no `error` member, and no endpoint the adapter
  has run against sends one; a gateway in front of one can. A send answered with a `null` `error`
  and no signature is of unknown outcome, and is followed to its end like any other, unless its
  HTTP status refuses it (401, 403, 429).
- **A reply without its value is a failed read, not an absence.** An account read answered without
  a `value` said that the account does not exist (`drv-setup init-deposit` then signed a first
  deposit), and a signature status answered without its row that the node does not know the
  transaction. A subscribe reply with neither an id nor an error is logged as a refused
  subscription; it was sent again every 5 s with nothing logged.
- **A replace and a list on one instrument are not sent together.** A list was admitted while a
  `modify_order` waited for its blockhash, and a `modify_order` while a list was unanswered. When the
  replace landed first, an order named in `deriverse_take_off` stayed on the book under its new venue
  order id. The later command is now denied: a list as with any unanswered replace, a replace
  `DERIVERSE_MODIFY_IN_FLIGHT`.
- **`examples/quoter`: an exit sends its mass cancel again.** A mass cancel refused, or lost, at a
  stop, at the start of `run --cancel-resting` or under `cancel-all` was not sent again: the
  command waited its time out and ended with the orders on the book. An order still open 5 s after
  the last mass cancel now gets another, until that time ends. The limit of three mass cancels per
  exit is gone.
- **`examples/quoter`: a mass cancel identical to one already signed is not counted as refused.**
  Two suspensions that start within one blockhash sign the same mass cancel twice. The client
  sends it once and refuses the second, which counted towards the stop `cancel_refused`.
- **`examples/quoter`: a ladder that could pass the inventory band is redrawn without waiting the
  steer file's `min_action_gap_ms`.** A fill booked while a list is in flight leaves that list
  sized for the inventory before it. It rested until the steer file's gap ended; now the config's
  gap applies.
- **`examples/quoter`: a gate answer on a side with no quote sends no list.** It sent the quotes
  that already rested again, for a transaction and their place in the queue.
- **`examples/quoter`: a modify identical to one already signed is not counted as refused.** The
  client does not send it, and it counted towards the stop `cancel_refused`.
- **`request_instruments` with a `start` or an `end` answers with every instrument.** The venue
  keeps no history of its definitions, and the engine trimmed the answer to none unless the
  bounds held the time of the last `connect`. A `warn` says that the bounds have no effect.
- **`request_instrument` and `request_instruments` answer from the last `connect`'s listing.** An
  instrument that listing no longer held was still answered.
- **An order whose cancel or replace this process saw refused is not warned of at `connect`** as in
  flight with no ledger entry.
- **`drv-setup keygen` creates the key file's folder** when it does not exist.
- **`drv-setup` and `drv-spot-order` escape the endpoint's text in a transaction error**, as the
  execution client's events do.
- **Line separators and bidirectional format characters in the endpoint's text are escaped**, as
  control characters are, in errors, reject reasons and log lines.

## 0.5.0 (2026-12-27)

A ladder of up to 32 orders replaced in one transaction, order events that come sooner, and a
start that asks the RPC endpoint for one program scan.

- `submit_order_list` with the parameter `deriverse_mass_replace` takes off every order the wallet
  has resting on an instrument and places a new list, in one transaction.
- The outcome of a transaction, and a fill by another trader, come from the transaction's log
  notification, without the reads that followed it.
- A node's two clients share one `getProgramAccounts` at `connect`, where 0.4.0 made four: it
  starts on RPC providers that ration that call, on a free Carbium key for one.
- A cancel sent as soon as its order is accepted takes the order off, where the endpoint's
  simulation could refuse it as not resting and leave the order on the book.
- Transactions can go through an endpoint of their own, skip its simulation, and be signed against
  a blockhash read ahead (`send_rpc_url`, `skip_preflight`, `blockhash_refresh_ms`; off by
  default).
- `examples/quoter` can quote a ladder, whose numbers change while it runs from a file.
- The README is rewritten as a user's guide.

For a strategy that uses none of the new parameters and settings, what changes is the source of the
order events and the scan at `connect` (Changed, below), and that a cancel of an order already gone
can cost its network fee (Fixed, below). Code needs a change when it matches
`execution::Role` or `execution::Effect` exhaustively, reads `rpc::ws::LogsNotification.slot`, or
builds a `TxSender` or a `DeriverseExecClientConfig` field by field, and when it uses the example
quoter's library.

### Added

- **README: Carbium, an RPC provider whose free key runs a node**, with the steps to a key, a
  command to try it, and what the free plan covers.

- **`DeriverseDataClient::instrument_id`**: the `InstrumentId` of a venue instrument number, from
  the directory the last `connect` read.

- **`examples/quoter`: a ladder mode.** A `[ladder]` table in the config (`[ladder.bid]` and
  `[ladder.ask]`, each `near`, `far`, `tilt`, `count` and `budget`, the bid's in USDC and the ask's
  in SOL; `steer_file`, `steer_poll_ms`) switches `dry-run` and `run` to a ladder of up to 32
  post-only quotes, drawn by `ladder::draw` around fair value at each decision and sent as one
  `submit_order_list` with `deriverse_mass_replace`. A list is sent when nothing rests, when fair
  value is `requote_steps` price steps from the resting ladder's centre, when the numbers or the
  gate's answer change, when an order of the resting ladder closes or a fill is booked since
  the resting ladder's list was sent, or when fewer quotes cross the venue's touch than at that
  list; none while a list is in
  flight or within `min_action_gap_ms` of the last list or mass cancel. Each side's budget is capped
  at its room to the inventory band's edge (the bid's at the far bid level's price) and, in `run`,
  at half the account's balance of its currency; a quote at or through the venue's opposite touch
  (only through it, where that side of the touch is the strategy's own quote alone), or of a side
  the gate withholds, is taken out. A list refused whole is one refusal in
  `rejects_in_row`, a list denied whole gives its transaction back, and `no_answer` reads the list
  in flight: past `answer_wait_s`, or landed with orders unanswered for 1 000 ms. A
  list in flight when a suspension begins is mass cancelled once each of its orders has an
  answer; one landed with orders unanswered stops the run, and the exit's mass cancels take it.
  A mass cancel refused under a suspension or after an empty drawing is sent again no sooner
  than `min_action_gap_ms` after it, and each refused in a row counts toward
  `max_cancel_refused_in_row`; at the exit a refused mass cancel is not sent again, in either
  mode. The numbers change while the quoter
  runs: a thread of its own reads `steer_file` (a JSON
  document of the same numbers and a `seq`) every `steer_poll_ms`, and its last valid content is in
  force; a refused or removed file changes nothing. With the table, `quantity_sol`,
  `half_spread_bps`, `skew_bps` and `requote_by` refuse the config. Events: `ladder` per list
  decided, before its send, `no_ladder`, `steer`, `steer_refused`; the start line adds `ladder`
  and the summary a `ladder` object (its `lists` and `quotes` count lists sent), with
  `requote_by` null in both. `config/ladder.toml` is a dust ladder. Without
  the table nothing changes. In the API: `ladder::check_numbers`, the modules `ladder_mode`,
  `ladder_list` and `steer`, `config::Numbers` and `config::LadderConfig`; `cli::ASSET_DECS`,
  `cli::CRNCY_DECS` and `cli::DRAW_SIZE_STEP_SOL` are public.

- **`examples/quoter`: the steer file takes `requote_steps` and `min_action_gap_ms`**, each
  optional and within the bounds of the config's key of that name; absent, the config's value is in
  force. The steered gap holds only a redraw of a resting ladder of the same version and gate
  answer: a mass cancel and every other list take the lesser of it and the config's. A change of
  either is a new version, and the `steer` event has the two values in force.

- **`examples/quoter`: the steer file takes a price `range`**, `{"min": <USD>, "max": <USD>}`, it
  and each of its prices optional. Fair value nearer to a limit than the nearest level suspends the
  ladder with one mass cancel; it is sent again once fair value is as far inside as the farthest
  level (with one level, `requote_steps` further than it). The range moves no quote and takes none
  out. Events `range_pause` and `range_resume`; `range` in the `steer` event; `range_pauses` in the
  summary's `ladder`. In the API: the module `range`, `pause::Kinds::range`,
  `steer::Published::range`; `steer::parse_steer` returns a `Published`.

- **`examples/quoter`: the steer file takes total amounts**, `"stop_after": {"id": <u64>, "usdc":
  <USDC>, "sol": <SOL>}`, it and each of its amounts optional: what the bids may spend and the asks
  may sell in all, net of what the other side's fills brought back, over the fills booked since the
  first version of that `id`. A side's budget is capped at what is left; a side with less left than
  one minimum order rests nothing until it has more. A `stop_after` event per change, and `run`
  keeps the last one in `<steer_file>.spent`, from which the next run goes on; a file there that is
  no count refuses `dry-run` and `run`. A side that rests more than it has left is redrawn or taken
  off without waiting a longer `min_action_gap_ms` of the steer file. A lost write of that file stops
  `run` with the reason `count_unsaved`; ` count=unsaved` on the last line, and exit 1, when it is
  still behind at the end. In the API: the module `stop_after`, `steer::Published::stop_after`,
  `ladder_mode::Inputs::left`, `ladder_mode::funds_one`, `quoter::QuoterArgs::count`,
  `runlog::RunLog::replace` and `replace_lost`, `runlog::Writer::replaced`,
  `ladder_list::ListState::rests`, `stops::StopReason::CountUnsaved`; `ladder_list::ListState::gap_ns`
  takes `over`.

- **`examples/quoter`: the config keys `commitment` and `data_commitment`**, each `processed`,
  `confirmed` or `finalized`, `confirmed` when absent; any other word refuses the config, naming
  the key. `commitment` is the execution client's `commitment`, given to the execution client of
  `run`; the adapter refuses `processed` there when `run` connects, and the quoter adds no check
  of its own. `data_commitment` is the data client's `commitment`, given to the data client of
  `dry-run` and `run`. `rebalance` and `cancel-all` take the adapter's defaults for both. In the
  API: `harness::build_node` takes the data client's config, which `harness::data_config`
  builds.

- **`submit_order_list` with the parameter `deriverse_mass_replace = true` replaces every order the
  wallet has resting on an instrument by a list of up to 32 post-only orders, in one
  transaction.** The execution client sends the list as one venue instruction 88
  (`SpotQuotesReplaceV2`) with its `MassCancel` flag: every order of the wallet on the
  instrument goes, on both sides, orders the node did not place included, then each order of the
  list is placed, bids first, each side in list order. Each order gets `OrderSubmitted`, in list
  order; at the landing each order of the node taken off gets `OrderCanceled` and each order of the list
  `OrderAccepted`, then `OrderUpdated` when the venue placed it at another price (a price off its
  step, or a post-only price that would trade). A list the venue refuses is one `OrderRejected` per
  order, with the old orders left; one that never lands is one `OrderCanceled` per order, with no
  venue order id, and is not sent again. A list is denied locally, every order, with nothing sent
  (`OrderDenied`): the client not connected (`SUBMIT_FAILED: not connected`); orders on two
  instruments, or more than 32; an order `submit_order` denies (its own reason), an order that is
  not a post-only GTC LIMIT order, or a contingent order (the others `another order was denied`);
  prices or quantities the instruction's ticks cannot carry (every price, and every quantity, is
  sent as a 32-bit multiple of the greatest common divisor of the list's); an order, a replace or a
  list on the instrument not resolved yet; more than 32 orders resting on the instrument
  (`UNSUPPORTED_ORDER_LIST: <detail>`). Without the parameter, or with any value but JSON `true`,
  a list is denied as before. The node's risk engine checks a list against the account's free
  balance, which excludes what the orders it replaces hold: a second list larger than what the
  first left free is denied by the node. The README's "Replacing a ladder" says what a strategy
  using it should know. In the API: `tx::build::PackedQuote`, `tx::build::quote_ticks`,
  `tx::build::MASS_REPLACE_MAX` (32), `TxBuilder::spot_mass_replace_ix` (the instruction, of 1 to
  32 quotes, bump 0, order type 3) and `TxBuilder::build_unsigned_tx` (the transaction
  `build_signed_tx` builds, for the context's signer, its signature 64 zero bytes; no key is read).
  `drv-mass-replace-tx` (example) prints, for a wallet given by its public key, the unsigned
  transactions of nine mass replaces (1 to 32 quotes, and two in one transaction), one JSON line
  each, for an unsigned simulation; it takes no keypair and sends nothing. `drv-node rest-ladder
  --ladder-a <file> --ladder-b <file>` rests ladder A from a file (`bid|ask <price> <qty>` a line,
  as `drv-quoter draw` prints it) with one such list, replaces it with ladder B, sends a list of
  one bid under the venue's minimum, which the venue refuses, and cancels ladder B, printing each
  event and, after each step, the node's open orders and a direct read of the venue; it refuses a
  ladder before sending anything (more than 32 quotes, a quote under the venue's minimum quantity
  at its price or over one and a half times it, a price off the venue's step, a quote less than
  200 bps behind its side's best price, a bid at or above an ask) and when the wallet has an order
  resting on the instrument.

- **`common::resting::instr0_min_qty_raw`: the venue's minimum quantity of a WSOL/USDC order at
  its price.** 0.05 at a price of 50 USDC or less, 0.02 above it, measured by unsigned simulation
  on 2026-12-16 (0.05 at 49.900 and at 50.000, 0.02 at 50.005; an order under it fails
  `InvalidQuantity`, 130, and a mass replace holding one fails whole). `drv-mass-replace-tx` sizes
  each quote with it and `drv-node rest-ladder` takes a quote from it up to one and a half times
  it. The execution client checks no minimum quantity, as before.

- **`examples/quoter`: the config key `signature_poll_interval_ms`**, the adapter's execution-config
  key of that name, given to the execution client of `run`; absent, the adapter's default (500
  ms); a value under 100 refuses the config. `rebalance` and `cancel-all` poll at the adapter's
  default.

- **`examples/quoter`: a ladder drawn from numbers, the module `ladder` and the command
  `drv-quoter draw`.** `ladder::draw(centre, bid, ask, venue, step_at, min_at)` gives, per side,
  `count` levels equally spaced from `near` to `far` on the ladder's price step (level 1 the
  nearest step price strictly beyond the centre; equal levels merged), each moved onto the
  venue's grid at its price as the venue moves an order's price (a bid floored, an ask raised,
  to a multiple of `step_at(price)`), every move reported in `moved`; levels of a side that land
  on one price are one quote of their summed shares. Sizes are linear from `tilt` to 2 − `tilt`
  times the flat share of the side's budget (an ask's budget in the asset, a bid's in the quote
  currency, each bid sized at its own grid price), floored to the size step; a size under the
  larger of `min_size` and `min_at(price)` at its grid price comes back in `dropped`; bids then
  asks, nearest first, at most 32 quotes (`MAX_QUOTES`), in raw integer units. Refused: more
  than 32, a tilt above 2·`TILT_FLAT`, a side's levels out of order, a step ≤ 0, a level with no
  price (`DrawError`). The module uses neither the adapter nor NautilusTrader. `drv-quoter draw
  --centre <price> --bid <near>,<far>,<tilt>,<budget>,<count> --ask … [--price-step]
  [--min-size] [--size-step]`, on the venue's step function and minimum quantity at a price,
  prints one `bid|ask <price> <qty>` line per quote, one `# dropped …` line per dropped quote and
  one `# moved bid|ask <from> -> <to>` line per moved level; it reads and sends nothing.

- **`send_rpc_url`, `send_api_key_path` and `skip_preflight`, execution-config keys: transactions
  sent through an endpoint of their own, and a first send that skips the endpoint's
  simulation.** With `send_rpc_url` set, every `sendTransaction` of the execution client, the
  first send and each resend, goes to that endpoint; every read (the blockhash, the statuses,
  `getTransaction`, `getEpochInfo`, the account and order state) stays on `rpc_url`'s, and the
  websocket on `ws_url`'s. A send error is read from the send endpoint's reply.
  `send_api_key_path` is that endpoint's key file, sent as `x-api-key` to it alone;
  `api_key_path`'s key never goes there. `send_api_key_path` without `send_rpc_url` is an error
  of `send_rpc_client()` (and so of `connect`) and of `endpoints()`, which names the send
  endpoint after the websocket: `, send <host> (api key)`. With `skip_preflight` the first send
  is `{"encoding":"base64","skipPreflight":true}` where it was preflighted at the commitment: a
  transaction the venue refuses then lands, fails and pays its network fee, and resolves at the
  poll by the existing rows of a landed transaction with an error. Both off by default: nothing
  changes. In the API: `TxSender` has a `send_rpc` field beside `rpc` (the same client for the
  old behaviour), `DeriverseRpcClient::with_skip_preflight`,
  `DeriverseExecClientConfig::send_rpc_client`, and `DeriverseExecutionClient::with_send_rpc`
  beside `with_rpc` for tests. `examples/quoter` takes `--send-rpc-url` and
  `--send-api-key-file` on `run`, `rebalance` and `cancel-all`, and the config key
  `skip_preflight` for `run`; `harness::exec_config` takes the send flags. On any endpoint, a
  send answered a 3xx status, or a 4xx one other than 401, 403 and 429, with a body that is no
  JSON (a page at a mistyped path) now names the status in its transport failure
  (`HTTP 404: …`), where it named a decode failure; the outcome stays unknown.

- **`blockhash_refresh_ms`, an execution-config key: a transaction signed against a kept
  blockhash read, with no read before its send.** At 0, the default, every transaction is signed
  against a `getLatestBlockhash` read made for it, as before. From 100 to 2 500, the client reads
  the blockhash while it is connected, each read that many milliseconds after the one before it
  ended, and signs a transaction
  against the latest read while it is younger than 5 s (`execution::BLOCKHASH_REUSE_MAX_AGE_MS`)
  by the monotonic clock and by the wall clock (a wall clock reading earlier than when the read
  was asked for makes it old), else against a read made for it. A transaction
  the ledger would refuse when signed against the latest read (one identical to a transaction
  the ledger holds, or on a blockhash the ledger knows to be expired) gets a read of its own;
  when that read returns the same blockhash the ledger refuses it before any send
  (`DERIVERSE_SUBMIT_ERROR: …`). The first of a run of failed refreshes is logged at warn. At 1
  to 99 or above 2 500 no client is built.
  `examples/quoter` takes the key for `run`.
- **`examples/quoter`: the run's compute budget is two config keys, `compute_unit_limit` and
  `priority_fee_microlamports`.** They are the adapter's execution-config keys of those names,
  given to the execution client of `run`; absent, the adapter's defaults (400 000 units, 1 000
  micro-lamports a unit). `compute_unit_limit` is 1 to 1 400 000, and the priority fee they give,
  ⌈limit × price / 10⁶⌉ lamports, at most 100 000. `rebalance` and `cancel-all` send at the
  adapter's defaults. The example's README gives the units its transactions used on mainnet (at
  most 24 333, a replace of two orders).

### Changed

- **The README is a user's guide**: reading quotes, choosing an endpoint, trading, settings and
  known limits. What an RPC endpoint can do is in `SECURITY.md`; how each release was tested stays
  in this file.

- **The clients of a process share their directory read.** A `connect` takes the directory another
  `connect` read less than 60 s before with the same `rpc_url`, `api_key_path`, `commitment`,
  `program_id` and `program_version`, and waits for such a read under way; a node with both clients
  makes one program scan, where it made two within a second of each other. An instrument the venue
  adds inside those 60 s is seen at the next `connect` after them. Clients whose configs differ in
  one of the five, and a client given its RPC client (`with_rpc`), each read for themselves, as
  before. In the API: `Commitment` implements `Hash`.

- **A client's directory read at `connect` is one program scan.** `resolve_directory` scans the
  instrument accounts, then reads the token-registry accounts of the mints they name by
  `getMultipleAccounts`, at most 100 a call; it scanned the registry as well. A provider that
  rations `getProgramAccounts` sees one a read. An instrument over a token whose registry
  account is absent is skipped with a `warn`, and an empty registry is no longer an error of its
  own: with every instrument skipped, the directory has none, which is. `drv-probe soak` reads
  the directory once, where it read it twice.

- **`execution::Role` gains `MassReplace(Vec<(u8, i64)>)` and `execution::Effect` gains
  `Listed { order, key, qty }`**, a mass replace's orders and the placing of one of them. Code
  that matches either enum exhaustively needs a change.
- **A sent transaction's outcome, and a fill of a resting order by another trader, come from the
  transaction's log notification.** The execution client's log subscription (`logsSubscribe`, at
  the client's commitment) carries a transaction's slot, its error and its log lines. A
  notification of a transaction the client sent is its poll's outcome when it has a slot and
  either an error or lines with no `Log truncated` marker among them: `Confirmed` with that slot,
  those lines and that error, and no count of venue instructions, with no `getTransaction` and no
  status read. A failed transaction is rejected from the notification's error, with the reason
  text a status read gives. A notification with no slot, or with no error and a cut log or no lines, starts a notified
  read of the transaction: `getTransaction` at once and, while it returns nothing or fails, again
  20 ms after each reply (`tx::send::WAKE_REREAD_MS`), 3 more times at the most
  (`tx::send::WAKE_REREADS`), since an endpoint can notify a transaction before its own
  `getTransaction` returns it
  ([#82](https://github.com/cryptomaltese/deriverse-nt-community/issues/82), closed by this
  change); a reply that holds the transaction is the outcome, and its count of venue instructions
  decides whether a cut transaction is whole, as before. A transaction's polls are registered for
  its notifications from before its send, so a notification that comes before the send's reply is
  the first poll's. The first status read comes `signature_poll_interval_ms` after the send, where
  it came at once, and a notification ends a pause at once; the poll restarted at `connect` starts
  at once, as before. With no notification (the websocket down, a notification missed), the status
  reads, the resends and the expiry proof run as before, from one interval after the send. A
  notification of another party's transaction that holds a fill or a revoke of ours is handed over
  from its slot and lines, with no read, when it has a slot, lines and no cut; else it gets a
  notified read, then `getTransaction` up to `execution::HINT_ATTEMPTS` − 1 more times
  `signature_poll_interval_ms` apart, where it was read up to `HINT_ATTEMPTS` times that far apart.
  A cancel's, a mass cancel's or a replace's outcome is applied sooner after it lands, so its
  take-off wait (when a fill's own event has not come) starts sooner. `ws_url`'s endpoint is a
  source of order events as `rpc_url`'s is (the README's "What the adapter trusts"); the execution
  client still refuses `processed`. In the API: `TxSender` has a field `wakes`, the
  polls a caller hands log notifications to (`tx::send::Wakes`, `Wakes::wake(&LogsNotification)`;
  `Wakes::default()` for a sender no caller hands any), `tx::send::notified_read`, and
  `tx::send::notified_transaction`, the transaction a notification gives (`None`: it is to be
  read); `rpc::ws::LogsNotification.slot` is an `Option<u64>`, `None` for a notification with no
  `context.slot`, where it was 0: code that reads it needs a change.
- **`examples/quoter` charges its books the network fee its config gives**, 5 000 lamports and
  the priority fee above per transaction, where it charged 5 400 whatever the client sent. The
  network fee, the result and the loss limits of a run at the defaults are unchanged. In the
  example's library, `Ledger::new` takes the lamports per transaction, `ledger::LAMPORTS_PER_TX`
  is gone (`Config::lamports_per_tx`), and `harness::build_node` takes the execution client's
  config where it took the keypair's path (`harness::exec_config` builds it).

### Fixed

- **A cancel sent right after its order's acceptance is no longer refused as not resting while the
  order rests.** The endpoint simulates a send on a state that can be older than the one an
  `OrderAccepted` came from. A `cancel_order`, or a mass cancel, simulated there failed with venue
  error 175 or 212, was reported `OrderCancelRejected(DERIVERSE_NOT_RESTING)`, and the order stayed
  on the book (seen on mainnet on 2026-12-26, a mass cancel sent on the `OrderAccepted`). To the
  execution client's cancels such a refusal decides nothing now: the same signed transaction is
  sent again at once without a simulation, and the landed transaction answers. A cancel the venue
  refuses with 175 or 212 because the order is gone therefore costs its network fee, where the
  simulation refused it at none, and its `OrderCancelRejected(DERIVERSE_NOT_RESTING)` comes with
  the landed transaction. A replace refused so is still
  `OrderModifyRejected(DERIVERSE_NOT_RESTING)`, nothing sent again. In the API:
  `TxSender::submit_leaving_to_chain`.

- **`examples/quoter`, ladder mode: a side whose capped budget puts a quote under the venue's
  minimum is drawn at a count the capped budget funds**
  ([#98](https://github.com/cryptomaltese/deriverse-nt-community/issues/98)), where its quotes
  under the minimum were dropped: once the capped budget was under `count` times the minimum,
  a flat side went from `count` quotes to none in one decision (seen on mainnet on 2026-12-20:
  six asks of 0.135 SOL capped at 0.113 SOL by the band, each share 0.018837 SOL, no ask at 170
  lists in a row). A side whose budget is capped under its budget in force (by the band, or by
  half the account's balance) and of which a quote is dropped is drawn at the largest count below
  its own at which none of its quotes is dropped, over the same `near` and `far` (five asks of
  0.0226 SOL there); with no such count it has no quote. A side not capped is drawn as before,
  its dropped quotes included, and the other side is unchanged. The `ladder` event names each
  quote's level at the count drawn. In the example's library, `ladder_mode::Drawing` gains
  `counts`, the count each side is drawn at.

- **`examples/quoter`, `drv-quoter draw`, `drv-node` and `drv-exec-live` size each order to the
  venue's minimum quantity at that order's own price** (`common::resting::instr0_min_qty_raw`:
  0.05 WSOL at a price of 50 USDC or less, 0.02 above), where they took 0.02 at every price, which
  the venue refuses at 50 or less (`InvalidQuantity`, 130). The quoter: a side whose size is under
  the minimum at its price has no order, as a side under 0.02 had none, and an `under_minimum`
  event (`bid`, `ask`) is written to `events.jsonl` when the sides under it change; `rebalance`
  takes the minimum at its MARKET order's bound over the node's last quote, computed as the
  adapter computes it (`execution::market_price_raw`), and waits for that quote; the execution
  client computes the bound again over a fresh read of the book when it sends, and an order under
  the minimum at that bound (one that fell to 50 USDC or less between the two reads) is refused by
  the venue (130), nothing filled; a `quantity_sol` under 0.02 is still refused. `drv-quoter
  draw` drops a quote under the larger of `--min-size` and the venue's minimum at its price
  (`ladder::draw`'s `min_at`). In the example's library, `inventory::order_sizes` gives the sizes before the minimum,
  `QuoteInput` loses `min_qty`, `Desired` gains `under_minimum`, and `rebalance::plan` takes a
  buy's and a sell's price where it took a minimum. `drv-node` and `drv-exec-live` take an
  order's minimum at the price the venue places it at, a BUY's floored to the price step and a
  SELL's raised to it (`common::resting::instr0_min_qty_on_step_raw`, new): an IOC bid limited at
  50.00135 is placed at 50.000, and is of 0.05. `drv-node`: each order but a ladder's is of
  the minimum at its price (`rest-replace`: each order the minimum at the lowest price it takes),
  and a `rest-touch --qty` under the minimum at the order's price is refused before anything is
  sent, with the minimum and the price named. `drv-exec-live`: each order but `sell-back`'s is of
  the minimum at its price; a `sell-back --qty` under the minimum at its MARKET bound over the
  pre-state's book is refused before anything is sent (the client computes the bound again over
  a fresh read when it sends, and an order under the minimum at that bound is refused by the
  venue, 130, nothing filled); `rest-touch`'s fact `sell_back` gives the `sell-back` command only
  for a fill that command's guard takes, at the bound over the post-state's book, and says a
  smaller fill stays in the wallet. The spec's rule of the minimum quantity states
  both bands. The execution client checks no minimum quantity, as before.

### Verified

- 1,002 tests (`cargo test --workspace --locked`), after the format check and the lints, on
  Rust 1.100.0.
- Read on 2026-12-26 and 27, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.78`, and the venue last changed the on-chain program at slot
  484,280,923 (2026-12-21). The runs of 26 and 27 December below are on that program.
- **This release's code ran on Solana mainnet on 2026-12-27**, through `drv-exec-live` and
  `drv-node` at their default configuration, at the venue's minimum size. An IOC order that could
  not match was cancelled, and an order denied as `UNSUPPORTED_POST_ONLY` sent nothing. A bid 500
  basis points under the best bid was cancelled on its `OrderAccepted`, once by `cancel_order` and
  four times by `cancel_all_orders`. The endpoint's simulation refused one of the four with error
  212; the order was `OrderCanceled` 0.45 s after its acceptance. Nothing filled, nothing rested
  at the end, and the venue account's balances were unchanged.
- **The ladder mode of `examples/quoter` ran on mainnet for four hours on 2026-12-26**, through the
  quoter's library with a reference price of its own, both clients at `finalized`, at commit
  `10891ae` (before the clients shared a directory read, and before the cancel's fix). 1,451
  ladders, each one mass replace, placed 13,618 orders; every one was accepted, and no ladder was
  refused. The 264 fills summed to the change of the venue account's WSOL to the unit. The
  requote distance, the least time between moves, the price range and the total amounts were each
  changed from the steer file while it ran. The inventory passed its band twice, by fills of a
  ladder whose replacement was on its way (issue 108).
- **The mass replace ran on Solana mainnet on 2026-12-18, through `drv-node rest-ladder` inside
  a node**, with the execution client as it was before a transaction's outcome came from its log
  notification (Changed). A ladder of 16 bids and 16 asks was placed in one transaction, accepted
  0.39 s after the submit; it was replaced by another 32 in one transaction, the 32 old orders cancelled and
  the 32 new accepted 0.54 s after the submit; a list holding one order under the venue's minimum
  was refused by the endpoint at preflight with error 130 (`custom program error: 0x82`), and the
  resting ladder stayed as it was; one mass cancel removed everything. After each step the
  venue's account held exactly the orders the node reported, order ids included. No order was
  filled. Not part of that run: a fill of a ladder order, a list sent while another is unanswered,
  and a refusal after landing.

## 0.4.0 (2026-12-13)

The venue's quote replace, and a strategy that uses it. `modify_order` and `modify_orders` now
move resting orders, in one transaction for up to 12 orders of one instrument that lands or
fails whole; on 0.3.0 every modify was denied. A requote of both sides is one transaction where
a cancel and a new order per side took four. `examples/quoter` is the two-sided post-only
quoter the adapter was soaked with, with the scripts of that soak (`tools/soak`); the README's
Execution section says what ran. For a strategy that does not modify orders, what changes is
under Fixed and in the last two entries of Changed: an order filled by a swap whose log lines
the runtime cut is now reported `FILLED` where it stayed open in the node (two cases, both
seen on mainnet); an order-state read with an order quantity below zero, or an order met
twice, is refused whole; a mass cancel that sends nothing for an order the node holds open
warns; and a reconnect's warning no longer fires for every order pending a cancel.
Code that matches `execution::Role` or `execution::Effect` exhaustively, copies a `Role`, calls
`execution::rebase`, builds an `execution::OrderState`, `Rebased` or `OrderTable` field by
field, or reads `DERIVERSE_NO_MODIFY` as the reason of every modify needs a change (Changed,
below). The repository is now a Cargo workspace; the adapter's dependencies
are unchanged.

### Added

- **`examples/quoter`: a two-sided post-only quoter on `WSOL-USDC.DERIVERSE`, as a second package
  of a Cargo workspace (`deriverse-quoter`, binary `drv-quoter`).** It runs in one `LiveNode` with
  the Deriverse data and execution clients and NautilusTrader's Hyperliquid data client, whose
  `SOL-USD-PERP` quotes are its reference price (`nautilus-hyperliquid` 0.69.0, default features
  off: `nautilus-model` stays at standard precision, and the package refuses to compile
  otherwise). It quotes around fair value with an inventory skew and band, requotes a resting
  order by `modify_order` / `modify_orders` (`requote_by = "replace"`, the default) or by cancel,
  pauses on a reference move, a fair-value gap or a stale feed, stops on loss limits, rejects,
  refused cancels or a missing answer, and exits with a mass cancel; it logs every order event,
  fill and markout of a run. Commands `dry-run`, `run`, `rebalance` and `cancel-all`. Two library
  seams, `Reference` (where the reference price comes from) and `QuoteGate` (consulted before
  quotes are placed; it can withhold a side), go to `run_cli`. Its README is its spec. Its tests
  include five that run it in a `LiveNode` over the adapter's scripted RPC. `drv-quoter dry-run`
  and `run` end in error at the node's build while `HYPERLIQUID_PK` is set: the binary takes no
  Hyperliquid key.
- **`tools/soak`: the scripts and the page of a mainnet soak of the quoter with dust**: a dry
  run, a live run (`rebalance`, `run`, `cancel-all`), a watcher that reconciles the start plus
  the fills with the venue account, and a digest of the modifies, fills, fees and profit and loss
  in bps of volume.
- **`modify_order` and `modify_orders` replace resting orders with the venue's quote replace:
  one transaction for up to 12 resting orders of one instrument, all or none.** The execution
  client overrides `batch_modify_orders`: one `SpotQuotesReplace` per command, one quote per
  member in member order, at the command's price (else the order's) and for the command's
  quantity less what the order filled (else what is left of it), as post-only when the orders
  are. Each order keeps its client order id and moves to its new venue order id by one
  `OrderUpdated` under its own modify command; a replace that fails is one
  `OrderModifyRejected` per order (`DERIVERSE_NOT_RESTING` for venue errors 175 and 212, the
  endpoint's reason at preflight, `DERIVERSE_PROGRAM_ERROR`, `DERIVERSE_EXPIRED`). A modify the
  quote replace cannot carry is denied locally, with nothing sent: members on two instruments,
  more than 12, two naming one order, a trigger price, an order not resting, an order whose
  instrument is outside the venue directory, a quantity at or below what the order filled,
  post-only and plain orders together, and an order whose replace
  is still in flight (`execution::DERIVERSE_MODIFY_IN_FLIGHT`, new). A fill of the old order
  that came before the replace reaches the node as the order's `OrderFilled`, or as a fill the
  node infers from the old order's status report sent just before `OrderUpdated`. A replace
  retained across a reconnect is polled again. The README's "Replacing quotes" says what a
  strategy quoting with it should know.
- **`drv-node rest-replace`.** A strategy rests a bid and an ask, replaces both with one
  `modify_orders`, then the ask alone with `modify_order`, cancels the bid with `cancel_order`
  and the ask with `cancel_all_orders`, and prints each event.
- **`TxBuilder::spot_quotes_replace_ix`: the venue's quote replace (instruction 34) of 1 to 12
  quotes of one instrument, in one instruction.** Each `QuoteArgs` gives a quote's side, its price
  and quantity in raw units, written as given, and the venue order id of the order it replaces;
  quote 0 comes first. The builder sends `bump` 0, `bail_on_order_not_found` 1 and the accounts
  of `NewSpotOrder`, and is `Err` for no quote, more than 12, or a side other than 0 or 1.
- **`drv-spot-order replace`: one quote replace of one or two resting orders.** `--old <id>
  --side bid|ask --price <p> --qty <q>` give quote 0, `--old2 --side2 --price2 --qty2` quote 1,
  and `--post-only` sends order type 3. A quote above 6 USD needs `--allow-large`, and one less
  than 200 bps behind the best price of its own side needs `--marketable`. It prints the
  signature, the outcome with its error, the venue program's compute units and each place, fill,
  rest, cancel and fee line of the transaction in log order, and exits non-zero when the
  transaction did not land or failed, or landed with none of those lines read in its logs.

### Changed

- **The repository is a Cargo workspace**, `examples/quoter` its second member. `cargo build` and
  `cargo test` at the root select the adapter alone, as before; CI builds, lints and tests
  `--workspace`, checks the adapter alone (`cargo check -p deriverse-nt --all-targets`), and
  checks the advisories of the whole workspace's dependencies. The adapter's dependencies are
  unchanged. A new `deny.toml` ignores one advisory of the quoter's dependencies, RUSTSEC-2026-0387
  (`crypto-bigint` 0.5, locked through the Hyperliquid client's signing stack; `drv-quoter` adds
  the data client alone, without a key).
- **The `LiveNode` test harness moved from `tests/node_resting.rs` to `tests/common/node.rs`**, so
  that the quoter's tests mount the same one; `swap_logs_on` fills an order on either side.
- **`execution::Role` gains `Replace(Vec<OrderKey>)` and is no longer `Copy`;
  `execution::Effect` gains `Replaced { old, new, side, quantity, price }` and
  `TakenOffShort(OrderKey, Entry)`.** Code that matches either enum exhaustively, or copies a
  `Role`, needs a change. `execution::rebase` takes the entries it keeps for open replaces
  (`deferred`), and its `open_submit` flag is `open_placement`. `TxLedger::records` lists every
  record, terminal or not. `execution::OrderState` gains `filled`, `execution::Rebased` gains
  `filled`, `filled_by_count` and `count_ahead`, and `execution::OrderTable` gains `counted`:
  code that builds one of them field by field needs a change.
- **`DERIVERSE_NO_MODIFY` carries a detail** (`DERIVERSE_NO_MODIFY: <detail>`), and is the reason
  of a modify the quote replace cannot carry, no longer of every modify.
- **An order's status reports state its whole quantity across a replace**: what its earlier
  venue orders filled plus its current one's quantity.
- **`cancel_order` and `generate_order_status_report` find an order by its client order id**
  when its venue order id, and the cached order's, name no resting order: a cancel built before
  a replace moved the order cancels the new one.
- **A submit or a replace in flight on an instrument (an open placement) holds back what used to
  wait on an open submit**: orders a read finds that the table lacks, held orders, kept hinted
  transactions. A read made after a replace landed and before it is applied keeps the old order
  instead of dropping it with an error; a mass cancel that lands after a replace of one of its
  targets is not rejected for want of a report.
- **`cancel_all_orders` warns when it sends nothing while the node holds an open order of the
  instrument that the client's table lacks** (`[log:mass-cancel-untabled]`). After a replace the
  client could not read whole, the new order is no entry until the next order-state read, and a
  mass cancel in between sends nothing for it
  ([#66](https://github.com/cryptomaltese/deriverse-nt-community/issues/66)).
- **An order-state read refuses an order entry whose quantity is below zero, and an order it
  meets twice**, as it refuses an entry of another client: the read is an error and nothing of
  it is used. A quantity is not bounded from above; the README's "What the adapter trusts"
  states what a forged one can do to the table's arithmetic.

### Fixed

- **An order that the settling order-state read showed filled in full stayed open in the node.**
  When fills the client could not read (their lines at or after a transaction's `Log truncated`
  marker) came before an order-state read's head and fills it had applied came after it, the
  re-base's difference left `remaining = 0`. That was handled as an inconsistency: the entry was
  kept as it was, the next reads dropped it with no event, the node's order stayed open, and
  every cancel or modify of it was denied `DERIVERSE_NOT_RESTING`. The re-base now takes the
  entry off and sends the order's status report, `FILLED`: the node books what it had not as one
  fill at the order's price, with no commission (`[log:rebase-filled]`). A difference that would
  leave less than nothing is still one error. Seen on mainnet on 2026-12-12, in a swap through
  many price levels whose 135 log lines the runtime cut
  ([#69](https://github.com/cryptomaltese/deriverse-nt-community/issues/69)). A fill after the
  marker of an order that rests no more at the next read is the entry below.
  A re-base takes its read as of one moment, as before: a reply whose order accounts are newer
  than its header and that also reflects a fill the client did not read counts the fills applied
  past the head twice, and at zero now closes an order that still rests (no such reply has been
  seen with a fill in it;
  [#50](https://github.com/cryptomaltese/deriverse-nt-community/issues/50)).
- **An order filled in full by fills the client could not read stayed open in the node.** When
  every fill of an order stood at or after a `Log truncated` marker, the reads after it no
  longer held the order and nothing said why: the entry was dropped with no event, the node's
  order stayed open, and every cancel or modify of it was denied `DERIVERSE_NOT_RESTING`. The
  venue counts the resting orders of a client that it fills in full (the instrument row's
  `filled_orders`, moved into the ClientPrimary header's `spot_filled_orders` at the client's
  next transaction there). The order-state read now carries that count, and a re-base that
  finds the count ahead of the orders the client's own fill lines emptied, by exactly the
  entries the read lacks, reports each `FILLED`: the node books what it had not as one fill at
  the order's price, with no commission (`[log:rebase-filled-counted]`). The rule needs the
  wallet's orders rows to be on one instrument; in any other case the entry goes with no event,
  as before, and the error line states the count. While the old order of a replace in flight is
  among the orders the read lacks, the count decides nothing at that read: an entry that goes
  there goes with no event. What the count is ahead by, up to the number of such orders, is
  kept for the read after, where it counts for whichever entries that read lacks. A settled
  read whose count is not the client's own, with no such entry, logs one info line
  (`[log:filled-count-ahead]`). The count is the wallet's: an order that is no entry of the
  client's (one placed by another program, or one of a submit not yet applied), filled in full
  in the same interval as an entry that left for another reason, is taken for that entry. Seen
  on mainnet on 2026-12-13, a swap of 109 log lines
  ([#69](https://github.com/cryptomaltese/deriverse-nt-community/issues/69)); the venue's
  counting was measured there with dust orders the same day. Not run on mainnet yet: the rule
  itself. Not counted by the venue: an order filled in part whose remainder it removes.
- **The reconnect warning of an order in flight with no ledger entry fired for every order
  pending a cancel.** It read submit entries only; it now accepts an order a cancel of the ledger
  targets, and one a replace of the ledger is for.

### Verified

- 731 tests (`cargo test --workspace --locked`: the adapter's 595 and the quoter's 136), after
  the format check and the lints, on Rust 1.100.0.
- Read on 2026-12-13, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- The quote replace ran on Solana mainnet on 2026-12-11 against that program, at the minimum
  size and 5% or more from the touch unless the step needed otherwise.
  - Through `drv-spot-order replace`, eleven replaces that landed and five refused at
    preflight with nothing sent: one quote and two; a price off the price step, rounded as a
    new order's; an ask sent before a bid, which the venue placed after it (bids first, then
    asks, each side in quote order); a post-only quote through the best ask, which rested at
    the best bid unfilled, and a plain one, which filled as a taker; a quantity up and down
    at an unchanged price, each a new venue order id; a bid that locked nearly the whole
    balance, replaced at the same size (the old order's funds are freed first); a replace
    naming an order that no longer rested (error 175) and one above the free balance (error
    132); a bid and an ask that crossed each other (error 323); two bids that both crossed,
    each filled inside its own group of lines.
  - Through a `LiveNode` at its default configuration (`drv-node rest-replace`, at commit
    `d87621c`): a bid and an ask rested 500 basis points from the touch; one `modify_orders`
    moved both in one transaction, each `OrderUpdated` 0.95 s later under a new venue order
    id; one `modify_order` moved the ask again; `cancel_order` took the bid under its new id
    and `cancel_all_orders` the ask. Six transactions, nothing filled, the balances unchanged.
- A strategy that quotes both sides, the one `examples/quoter` is built from, ran on mainnet
  on 2026-12-11 in a `LiveNode` at its default configuration, with bids and asks of 0.15 WSOL
  and its requotes sent as quote replaces.
  - At commit `dc372b3`, four hours: 1,617 orders, 3,888 order moves in 2,959 replace
    transactions (929 of two orders) and 1,454 fills, every one `OrderFilled`, maker, with its
    trade id; the fills summed to the change of the venue account's WSOL to the unit. 3,469
    moves were answered by an `OrderUpdated` at the price and quantity asked, 0.89 s after the
    modify at the median and 3.97 s at the longest, and the node timed none out; 248 were
    refused `DERIVERSE_NOT_RESTING`, their order filled or cancelled first; 171 had their
    order close with the modify out. 157 of the two-order replaces were refused whole, one of
    their orders just filled. A partly filled order was replaced 210 times, each update
    carrying the filled quantity plus the new one. 18 transactions not seen 2 s after their
    send were sent again and all landed. Twice a mass cancel was confirmed before a placement
    on its instrument had been applied, and the client held it for the placement. One mass
    cancel landed just after its order was filled whole: its transaction held no line for the
    order, and the cancel was answered `OrderCancelRejected` (`DERIVERSE_PROGRAM_ERROR: no
    cancel report`) 16 ms before the fill's `OrderFilled`. The endpoint reset the WebSocket
    three times, and no fill was left to the scan.
  - `examples/quoter` itself (`drv-quoter`, its reference price from NautilusTrader's
    Hyperliquid data client in the same node) at commit `a05702a`, 15 minutes and 46 fills,
    then four hours: 737 orders, 2,830 order moves in 2,208 replace transactions (622 of two
    orders) and 740 fills, every one `OrderFilled`, maker, with its trade id; the fills summed
    to the change of the venue account's WSOL to the unit, and nothing rested after its exit.
    2,503 moves were answered at the price and quantity asked; in 19 the order came back
    larger than asked, by a fill that landed after the replace was sent; in 10 the venue
    rested a post-only quote that would have crossed one to three price steps away; 176 were
    refused `DERIVERSE_NOT_RESTING`. 20 transactions were sent again and all landed. The
    endpoint reset the WebSocket five times, and no fill was left to the scan. The quoter's
    README gives the run's result in basis points of its volume.
  - Not run on mainnet: a replace of more than two orders; a modify the node timed out
    (`INFLIGHT_TIMEOUT`); a replace whose transaction expired.
- The venue's count of a client's filled orders was measured on mainnet on 2026-12-13 with
  six dust orders of 0.02 WSOL, the client's account header and its orders row of the
  instrument read in one reply before and after each. A resting order filled in full adds
  one to the row's count at its fill, and the client's next transaction on the instrument
  moves it into the header's; the sum of the two is what the order-state read takes. A
  resting order filled in part whose remainder the venue removes is not counted, and an
  order that fills as a taker is not counted either.
- `examples/quoter` ran one hour on mainnet on 2026-12-13 at commit `409f371`: 75 orders, 615
  order moves in 414 replace transactions and 78 fills, every one `OrderFilled`, maker, with
  its trade id; the fills summed to the change of the venue account's WSOL to the unit, and
  nothing rested after its exit. A move was answered 0.83 s after the modify at the median
  and 1.45 s at the longest; 21 moves and 4 cancels were refused `DERIVERSE_NOT_RESTING`,
  their order filled or cancelled first. The endpoint did not reset the WebSocket and no
  fill was left to the scan. Every order-state read agreed with the table, and at each the
  venue's count of filled orders equalled the client's own: no line of a count ahead was
  logged.
  - Not run on mainnet: an order reported `FILLED` by a re-base, or by the venue's count.
- Live on Solana mainnet on 2026-12-13, at commit `409f371`, against that program, without a
  fill.
  - Through the client (`drv-exec-live`): a FOK order denied locally; an IOC that cannot
    match, canceled at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled; `rest-cancel` and
    `rest-mass-cancel`: a post-only bid 500 basis points under the best bid each, accepted,
    one cancelled by the strategy's `cancel_order` and one by its mass cancel;
    `rest-replace`: a bid and an ask rested 500 basis points from the touch, both moved by
    one `modify_orders`, the ask again by `modify_order`, the bid cancelled by `cancel_order`
    and the ask by `cancel_all_orders`. Nothing left resting.
  - The wallet's token balances were the same before and after.

## 0.3.0 (2026-12-11)

Six fixes for resting orders and the transactions that carry them, and one for the account
state. Six were found by running a strategy that quotes both sides through a `LiveNode` on
mainnet, and the README's Execution section says what ran; the seventh, an order-state read
of two moments that could count a fill twice, was found in the code and not observed. On
0.2.x a maker's fill is lost when it stands in a route whose logs the runtime cut, reaches the
node seconds late when the order is taken right after it lands, and reaches it with no trade
id and no commission when a cancel of the order is confirmed first; an order can leave the
client's table on one order-state read that is not of one moment; an order is rejected when
the node that preflights it does not hold its blockhash, and a transaction that does not land
is never sent again; an `AccountState` can show a balance off by a resting order's quantity
until the next read. If you rest orders on 0.2.x, upgrade.
Code that builds on `rpc::TransactionRead`, `TxOutcome`, `SubmitOutcome`, `execution::apply`,
`SolanaRpc`, `TxSender::submit_and_confirm` or `TxLedger::insert_before_send` needs a change
(the second entry of Fixed, and Changed, below).

### Fixed

- **A fill just before a cancel or a revoke reached the node without its trade id and
  commission (0.2.0, 0.2.1, 0.2.2).** A cancel, a mass cancel and the venue's revoke of a
  remainder each say what was left of the order when it left the book. When the transaction of
  a fill before it reached the client after it (the fill's log notification a few hundred
  milliseconds behind the cancel's confirmation), the line left less than the client held: the
  client sent the order's `CANCELED` status report in place of `OrderCanceled`, the node booked
  the difference as a fill it inferred, with no venue trade id and no commission, and the
  fill's own transaction, read just after, named no order any more. Such a transaction, handed
  over by a cancel's or a mass cancel's poll or by a notification, is now not applied at once:
  it is handed over again `signature_poll_interval_ms` later, `execution::HINT_ATTEMPTS` (3)
  hand-overs in all. A fill whose transaction arrives meanwhile is the order's maker
  `OrderFilled`, with its trade id and rebate, followed by `OrderCanceled`. `OrderCanceled` for
  such a cancel, and every other event of its transaction, can come up to
  (`HINT_ATTEMPTS` − 1) × `signature_poll_interval_ms` later (1 s at the defaults); with no fill
  in that time, the last hand-over sends the status report as before. A cancel or a mass cancel
  of the same order sent during the wait is answered as one sent before a cancel's confirmation
  arrives always was: the venue refuses a second cancel as not resting
  (`OrderCancelRejected(DERIVERSE_NOT_RESTING)`), and a mass cancel, whose transaction holds no
  line for the order, answers `OrderCancelRejected(DERIVERSE_PROGRAM_ERROR: no cancel report)`
  for it; the first cancel's `OrderCanceled` comes at the end of its wait. Each hand-over that
  waits, and the one that ends the wait, is logged at `info` with `[log:take-off-wait]`.
- **An order refused at preflight with `Blockhash not found` was rejected, and a transaction
  that did not land waited out its expiry proof (0.1.0 to 0.2.2).** The client sent each
  transaction once, preflighted, and left resending to the endpoint. A send whose preflight ran
  on a node that did not hold the transaction's blockhash, though the blockhash was current, was
  answered `Transaction simulation failed: Blockhash not found`, with nothing forwarded, and the
  order took `OrderRejected`. A transaction that did not land stayed unseen until the expiry
  proof, about 141 s at mainnet slot times, and its order then took `OrderCanceled` (a cancel,
  `OrderCancelRejected(DERIVERSE_EXPIRED)`). While a transaction's latest status read
  finds nothing and the height proof of its expiry has not been read, the client now sends it
  again, the same signed bytes, as `sendTransaction` with `skipPreflight: true` and
  `maxRetries: 0`, at the first poll 2 s (`tx::send::REBROADCAST_INTERVAL_MS`) or more after its
  last send; a status seen and then gone resumes the resends. One resend of a transaction is in
  flight at most, no poll waits for one, and a resend's reply decides nothing. A send answered
  with `error.data.err` `"BlockhashNotFound"` leaves the transaction pending: while the
  client's height read has not passed its last valid block height, it is resent at the first
  poll, and it lands or its expiry is proven; once that read has passed it (the blockhash was
  expired), nothing is resent, and the expiry proof cancels the order. Every other error reply
  to a send is rejected as before. A resend is not simulated: a transaction the endpoint would
  have refused at preflight, whose first send was answered `BlockhashNotFound` or was lost in
  transport, can land and fail on chain; its fee is paid, and the order takes the event of a
  transaction that landed with that error (`OrderRejected(DERIVERSE_PROGRAM_ERROR: …)`),
  without the simulation's log lines. Cancels and mass cancels are resent alike; the poll restarted at `connect` resends
  nothing, and a transaction seen at its first status read costs no extra call. The `deriverse
  tx:` line also carries the blockhash and the `context.slot` of the read that gave it, and the
  client logs at `info` each resend, the height proof's `slot_A`, the expiry proof's
  `context.slot`, and a `BlockhashNotFound` taken as pending. For code that builds on this
  crate's types: `SolanaRpc` has `resend_transaction`, `get_latest_blockhash` yields the reply's
  `context.slot` third, and `TxSender::submit_and_confirm` returns `SubmitOutcome`, a send
  answered with another signature being polled inside it. The ledger now admits a signature at
  most once in its life (the signature's own poll resends it): it keeps the highest block
  height it has read and refuses, before any send, a transaction whose last valid block height
  is below it, with `DERIVERSE_SUBMIT_ERROR: blockhash expired: …`. A `getLatestBlockhash`
  reply with no `context.slot`, or whose `lastValidBlockHeight` is above its `context.slot` +
  150, is a failed read (`DERIVERSE_SUBMIT_ERROR: getLatestBlockhash: …`, nothing sent), and
  raises no height (`tx::send::check_blockhash_read`). Before, an endpoint that served an expired
  blockhash again could have an order sign the bytes of an earlier order that had landed, and
  a send reply that left the outcome unknown had the new order polled to that earlier landing
  (`TxLedger::insert_before_send` returns `tx::send::Refusal`).
- **An `AccountState` could mix two chain states (0.1.0 to 0.2.2).** The account-state read
  took the ClientPrimary account (the Token rows and the `SpotOrders` rows) in one
  `getAccountInfo`, then each orders row's `SpotClientInfo` (available and in-orders tokens) in
  one more each. A transaction of the wallet that landed between two of those calls put them in
  different chain states: after a cancel, a token's total was short by the canceled order's
  quantity, after a placement over by it, until the next read; and when the transaction released
  the wallet's orders row, the read failed with `SpotClientInfo of instr 0 belongs to client 0,
  not 65` (logged at `error`; at `connect`, `connect`'s `Err`). No order event or fill was
  affected. The read is now rounds of one `getMultipleAccounts` each: the ClientPrimary account
  alone, then it and the whole `SpotClientInfos` account of each orders row the round before
  read. The first round whose ClientPrimary rows are those rows is the read, every account of it
  decoded from that one reply, its slot the reply's `context.slot`. Rows that change between
  every two of `execution::ACCOUNT_STATE_ROUNDS` (3) rounds are an `Err`. While its rows hold
  still, a read with no orders row is one call and one with any is two. A reply that is itself
  not of one moment (the last entry here) still gives such a balance for one read: once in an
  hour of two-sided quoting on mainnet, where the read of several calls gave about eight
  ([#50](https://github.com/cryptomaltese/deriverse-nt-community/issues/50)).
- **A fill of a resting order inside another party's transaction whose logs the runtime cut
  was lost (0.2.0, 0.2.1, 0.2.2).** Solana keeps at most 10,000 bytes of a transaction's logs
  and writes `Log truncated` in place of the first line over that cap; aggregator routes that
  pass through the venue reach it. The client read no line of such a transaction when it was
  not one of its own, though every line before the marker is whole. A fill whose line stood
  before the marker was not applied; the next order-state read no longer held the order, the
  re-base dropped the entry with no event, the node's order stayed `ACCEPTED`, and a cancel of
  it was denied. The client now reads every transaction it applies, its own included, up to
  its first `Log truncated` line, and never a line at or after it: that fill is the order's
  maker `OrderFilled`, with its trade id and rebate. A transaction whose venue invocations do
  not all close before the marker (the count of venue instructions below) is read up to the
  marker, with one error naming the cut; the order-state reads that follow settle what the cut
  held, as before. A fill whose line stands at or after the marker, of an order that rests no more,
  still reaches the node in no event. 0.1.x rested no order; there, an IOC of the client's own
  whose logs were cut took the anomaly row, as it still does when its invocation is cut.
- **A fill read before the client applied its order's own submit reached the node late
  (0.2.0, 0.2.1, 0.2.2).** A resting order can be taken in the slot of its submit or the next
  one, and the taker's log notification can reach the client before the submit's own poll has
  applied the submit. The client read the taker's transaction, found that its line named no
  order it held, and left the transaction to the scan of the next settled order-state read: the
  fill reached the node up to two `order_state_interval_secs` later, and meanwhile the node held
  the order `ACCEPTED` and the venue refused each cancel of it
  (`OrderCancelRejected(DERIVERSE_NOT_RESTING)`). The client now keeps such a transaction while
  the instrument of each such line has a submit in flight, and hands it to the hint again after
  each submit's outcome: the fill is the order's maker `OrderFilled`, with its trade id and
  rebate, right after its `OrderAccepted`. A transaction whose order no submit makes an entry
  is left to the scan when no submit is left in flight, as before. When an order-state read of
  the instrument settles past the fill's line before the submit's outcome, the line is not
  read, as when the transaction was left to the scan. At most
  `execution::HINT_KEPT_MAX` (64) are kept; `stop`, `disconnect` and `dispose` drop them.
- **A resting order left the client's table on the word of one order-state read (0.2.0, 0.2.1,
  0.2.2).** One `getMultipleAccounts` reply is not always of one moment: the instrument's header
  can be newer than its order accounts, or the whole reply a slot ahead of its `context.slot`;
  and the transaction that took an order off the book can be missing from the signature page
  when the scan reads it. When such a read lacked an order the table held and the scan found no
  report of its leaving, the re-base dropped the entry with an error and no event. A cancel of
  the order was then denied until a later read brought the entry back, and a fill of it whose
  line stood below that read's head, or whose transaction the page listed only later, reached
  the node in no event. A read on which the re-base would take an entry off is now dropped,
  with one warning, when its instrument is not marked, and the instrument is marked; the scan
  of the read after it covers both intervals, and a fill it finds is the order's maker
  `OrderFilled`. At such a read of a marked instrument the re-base runs as before, and an entry
  the read lacks goes with the error. A read that agrees with the table, and a re-base, unmark
  the instrument. A read that only holds an order the table does not, or a lower `remaining`,
  is acted on at once, as before.
- **An order-state read of two moments could count a fill twice, or make an entry again of an
  order that had left (0.2.0, 0.2.1, 0.2.2); not observed on mainnet.** The re-base compares a
  read with the table as of the read's sequence head, as if every account of the reply were of
  that head's moment. When the order accounts were newer than the header by a fill the client
  had already applied (its line at or past that head), the re-base lowered the entry by that
  fill a second time: the order's status report stated the fill twice, and the node booked the
  second as a fill it inferred, with no trade id. When the header was newer than the order
  accounts, and the client had applied the cancel or the fill that took an order off below that
  head, the re-base made the order an entry again and sent its `ACCEPTED` report: a node that
  holds the order closed ignores it, and the entry went at a later read with an error. The
  re-base now leaves an entry whose `remaining` in the read is what the entry's first fills past
  the head, in sequence order, left of it, and makes no entry of an order that a movement of
  the table still kept for the settle names: the movements of every report the client applied,
  less those below the head of a read it settled since. A fill whose line no feeder reads, below
  the read's head and equal in quantity to such first fills, now moves the entry at a later
  read, and reaches the node in no event when a fill the client reads empties the order first.
  A read whose order accounts still hold an order after a read past its leaving was settled
  still makes it an entry again. A read that differs from the table by such fills and by
  something else besides (a fill the client has not applied) is acted on as before, the
  applied fill counted twice.

### Changed

- **An entry the chain no longer holds, with no report of its leaving that the client can read,
  goes one order-state read later**: at a read that lacks it while its instrument is marked,
  with the same error, the first such read of an unmarked instrument being dropped. A read that
  lacks an entry and also holds an order the table does not is dropped whole: that order is
  adopted one read later, and a fill of it before then is in no event. A fill of an entry
  reaches the node by the settling of the first read at or past its slot, or of the read after
  it when that one is dropped: up to three `order_state_interval_secs` after its slot, from
  two.

- **`getTransaction` counts the venue program's instructions**, top-level and inner, each
  program read through the message's account keys and `meta.loadedAddresses`; none when the
  reply holds no inner instructions.
- **A transaction the scan applies to an order of the client's is logged at `info`**,
  `deriverse: scan applied tx <signature> at slot <slot> to orders of ours: <n> effect(s)
  [log:scan-apply]`. An effect is an event of the order, the status report sent in an event's
  place, or a line of the client's own cancel that names no order it holds. A transaction with
  none, such as another trader's with no line of ours, logs nothing; nor does a cancel of the
  client's own whose lines name none of its targets, where each target's `OrderCancelRejected`
  is the record.
- **A reconcile check is a divergence only at a slot newer than the last the feed applied.**
  The data client's check of each instrument every `reconcile_interval_secs` compares the top
  prices it reads with the last quote's. A check that found other prices was counted in
  `FeedFreshness::reconcile_divergence_count` and logged `deriverse reconcile divergence for
  <id>: REST wins (slot N)` before its slot was tested: at a slot not newer than the last the
  feed applied it emitted nothing and was counted again in `drops_stale_count`, and the line
  said REST won. `reconcile_divergence_count` (printed by `drv-probe soak` as "reconcile
  divergences") now counts only checks at a newer slot; a check at a slot not newer is counted
  in `drops_stale_count` alone. Each logs one `WARN` line with the check's slot `N`, the feed's
  last applied slot `M`, and the raw top bid/ask prices of the check and of the last quote:
  `deriverse reconcile divergence for <id>: read at slot N, newer than last_slot M; top bid/ask
  ..., last quote ... (raw)` and `deriverse reconcile read of <id> dropped: slot N not newer
  than last_slot M; top bid/ask ..., last quote ... (raw)`. `M` is read just before the slot
  test in the first line and just after the drop in the second.
- **For code that builds on this crate's types:** `rpc::TransactionRead` has a fourth member,
  `venue_instructions: Option<u32>`; `TxOutcome::Confirmed`, `SubmitOutcome::Confirmed` carry
  it; `execution::apply` takes it after the logs. `decode::logs::venue_lines` and
  `decode_reports` stop at the first `Log truncated` line; `decode::logs::invocations_closed`
  is new.

### Verified

- 520 tests (`cargo test --locked`), after the format check and the lint, on Rust 1.100.0.
- Read on 2026-12-11, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- A strategy that quotes both sides ran on Solana mainnet from 2026-12-09 to 2026-12-11, in a
  `LiveNode` at its default configuration: post-only bids and asks of 0.02 WSOL on WSOL/USDC,
  later of 0.15 WSOL, replaced as the price moved, with single cancels and mass cancels. It is
  not part of this repository.
  - On 0.2.2 (`bb0a07f`): three fills, then the run ended. The third, of an ask, stood in a
    route whose logs were cut 81 lines after it; no event reached the node, its order stayed
    `ACCEPTED` and its cancels were denied (the cut-logs fix above).
  - With the client reading up to the cut (the change merged as `a44e4d5`), 15 minutes: 244
    orders and 37 fills, each one `OrderFilled`, maker, with its trade id and rebate. Three
    stood in transactions with cut logs, 12 to 54 lines before the marker: all 1,994
    successful transactions on the instrument in the run's window were read and each fill
    matched to its line.
  - At commit `a44e4d5`, four hours: 3,111 orders, 2,656 cancels, 51 mass cancels and 733
    fills, each one `OrderFilled`, maker; the fills summed to the change of the venue
    account's WSOL to the unit. 25 fills reached the node 6 to 11 s late, each read before
    its order's own submit was applied; and once the client dropped an order that still
    rested, on an order-state read whose header was past its order accounts (the late-fill
    and the order-state fixes above).
  - At commit `227f4a9`, one hour: 765 orders and 154 fills, each one `OrderFilled`, maker;
    the fills summed to the change of the venue account's WSOL to the unit. Five fills were
    read before their order's submit was applied, and each followed its `OrderAccepted` at
    once. No order-state read was dropped.
  - At commit `227f4a9`, with bids and asks of 0.15 WSOL, four hours: 4,797 orders and 1,370
    fills, every one maker; the fills summed to the change of the venue account's WSOL to the
    unit. 116 fills were read before their order's submit was applied. Nine reached the node
    from a cancel's report, with their quantity and price, no venue trade id and no rebate
    ([#48](https://github.com/cryptomaltese/deriverse-nt-community/issues/48); the first fix
    above). The endpoint reset the WebSocket three times and the client reconnected in 250 ms
    each time. Two orders' transactions never landed, and each was `OrderCanceled` 141 s after
    its submit (the second fix above sends such a transaction again).
    About eight times an hour an `AccountState` held a total off by a resting order's quantity
    for one read (the account-state fix above).
  - At commit `340a19a`, the same sizes, one hour: 799 orders and 173 fills, every one maker;
    the fills summed to the change of the venue account's WSOL to the unit. One `AccountState`
    was off that way, its accounts read in one reply that was not of one moment
    ([#50](https://github.com/cryptomaltese/deriverse-nt-community/issues/50)). Three fills
    reached the node from a cancel's report.
  - At commit `bcde7dd`, the same sizes, four hours: 3,747 orders and 826 fills, every one
    `OrderFilled`, maker, with its trade id; the fills summed to the change of the venue
    account's WSOL to the unit. Three take-offs that left less than the client held (two
    cancels, one revoke by the venue) waited, and each earlier fill was read 0.14 to 0.56 s
    into the wait: no fill reached the node from a report. Seven transactions not seen 2 s
    after their send were sent again, once or twice, and all landed, 12 to 27 slots after
    their blockhash was read. No order was refused at preflight, none waited out its expiry
    proof, and no `AccountState` was off. The endpoint reset the WebSocket twice; one fill
    landed while the socket was down and was `OrderFilled` about 6 s later, by the scan of the
    next settled order-state read
    ([#56](https://github.com/cryptomaltese/deriverse-nt-community/issues/56)).
  - At commit `c2cf6e0`, the same sizes, one hour: 1,065 orders and 281 fills, every one
    `OrderFilled`, maker, with its trade id; the fills summed to the change of the venue
    account's WSOL to the unit. One cancel that left less than the client held waited, and
    the earlier fill was read 0.07 s into the wait. Three orders not seen 2 s after their
    send were sent again and accepted about 3 s after it. One order was refused at preflight
    with `BlockhashNotFound`, sent again at the first status read and accepted 0.8 s after
    its send. No `AccountState` was off. The endpoint reset the WebSocket twice, and no
    fill was left to the scan.
  - Not run on mainnet: an order kept past one order-state read that lacks it; a re-base on a
    read of two moments. Not run inside a node on mainnet: a fill of an order found at
    `connect`.
- Live on Solana mainnet on 2026-12-11, at commit `6a9ca04`, against that program, without a
  fill.
  - Through the client (`drv-exec-live`): a FOK order denied locally; an IOC that cannot
    match, canceled at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled; `rest-cancel` and
    `rest-mass-cancel`: a post-only bid 500 basis points under the best bid each, accepted,
    one cancelled by the strategy's `cancel_order` and one by its mass cancel, nothing left
    resting.
  - The wallet's token balances were the same before and after.

## 0.2.2 (2026-12-09)

A fix for resting orders: the first order a process rested on an instrument could lose its fill
when the fill's log notification was not applied. It was found by running the `drv-node`
example on mainnet with the log notifications withheld, and the fixed client ran the same way;
the README's Execution section says what ran. The example gains the commands those runs used.
If you rest orders on 0.2.0 or 0.2.1, upgrade.

### Added

- **`drv-node rest-mass-cancel`: the example's strategy cancels its resting order with one mass
  cancel.** It sends `rest-cancel`'s order, under the same guards and `--below-bps` bounds, and
  on its `OrderAccepted` calls `cancel_all_orders` of the instrument with no side, which the
  client sends as one `SpotMassCancel`. The mass cancel takes every order the wallet has
  resting on the instrument; like the other two resting commands, it sends nothing when the
  node already holds an open order there. It passes on what `rest-cancel` passes on. A mass
  cancel not answered within the answer wait is followed by one more `cancel_all_orders` and
  the wait for the order to close, and the run fails.
- **`drv-node rest-touch --qty <q>`** (default 0.02, 0.02 to 0.06): the order's quantity, read
  by the order, the free-balance guard and the spend cap, which stays at 4 USD. Above 0.04, a
  fill can leave the venue's minimum resting. When the fill wait ends with the order open, the
  run prints the node's order status, filled quantity and quantity left at that moment.

### Changed

- **`drv-exec-live sell-back --qty` takes up to 0.08** (was 0.03): the most one
  `drv-node rest-touch --qty` run buys, and a remainder under the venue's minimum. Its spend cap
  of 4 USD at the best bid still applies.
- **`drv-node rest-touch` passes a cancel refused as `DERIVERSE_NOT_RESTING` when the order ends
  `CANCELED`.** A partial fill whose remainder the venue removes can reach the strategy after
  its cancel was refused: the node's order then ends `CANCELED` with that fill, which is the
  venue's state. A cancel refused for another reason still fails the run unless the order ends
  `FILLED`.

### Fixed

- **A resting order's fill that no hint applied, before the first order-state read after the
  order rested, was lost (0.2.0 and 0.2.1).** Two triggers, each with the fill's log
  notification lost or read before the order's own submit was applied:
  - the first order a process rests on an instrument it had no order on at `connect`:
    `connect` reads no order state of such an instrument (the wallet holds no orders row
    there), so the instrument had no `base`, and the scan of the settle that found the order
    gone returned without reading the instrument's signature page;
  - the first order a process rests on an instrument after its orders there are gone and the
    wallet's orders row with them: the instrument is no longer read, and its `base` stayed at
    a read from the last time it was read, minutes or hours old. The settle's scan of the
    window from there met a page of `HISTORY_SCAN_MAX` signatures that did not reach back to
    it on a busy instrument, and was refused (one warn).

  Either way the re-base then dropped the entry with one error and no event: no
  `OrderFilled`, the node's order stayed `ACCEPTED`, and its cancel was denied with
  `DERIVERSE_NOT_RESTING`. A fill whose transaction also removed what was left of the order
  ended the same way; a partial fill that left the order resting reached the node only as the
  fill a re-base's report states, at the order's price and with no commission. Now an
  order-state pass drops the `base` and any unsettled read of an instrument with no entry, no
  orders row and no open submit, and an entry the submit makes on an instrument with no
  `base` gives it `base = (slot − 1, N.seq_no)` (spec §1.9 Table, Apply): that settle's scan
  covers the window from the submit, reads the page and applies the fill's transaction, one
  maker `OrderFilled` with the rebate.
  Submits are polled independently and can be applied out of chain order: while no read has
  given the instrument its `base` since, a later-applied submit's entry lowers it to the lower
  slot and the lower head, so a line of the earlier order is not skipped.

### Verified

- 456 tests (`cargo test --locked`), after the format check and the lint, on Rust 1.100.0.
- Read on 2026-12-09, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- The `drv-node` example ran on Solana mainnet on 2026-12-09, in a `LiveNode` at its default
  configuration, post-only bids on WSOL/USDC.
  - A whole fill, at commit `2a70e1e`: a bid of 0.02 at the best bid, filled 5.2 s after its
    acceptance; one `OrderFilled`, maker; the order ended `FILLED`.
  - `rest-mass-cancel`, at commit `9d2eb73`: `Submitted`, `Accepted`, and `Canceled` 0.93 s
    after the acceptance, from one `SpotMassCancel`; nothing filled.
  - `rest-touch --qty 0.06`, at commit `9d2eb73`: filled for 0.013682098; the 0.046317902
    left rested 1.7 s and a second transaction filled it; two `OrderFilled`, maker; the order
    ended `FILLED`.
  - With the log notifications withheld by a relay (`--ws-url`), at commit `2a70e1e`: a bid
    of 0.02 was filled whole three slots after it was placed; no event reached the node, its
    order stayed `ACCEPTED` and its cancel was denied (the defect fixed above).
  - The same at commit `157a283`: a bid of 0.02 was filled for 0.008101458 3.2 s after
    `connect`, before the first order-state read, and the venue removed what was left; one
    `OrderFilled`, maker, with its trade id and rebate, then `OrderCanceled`, 7.6 s after the
    notification was withheld. The scan (`getSignaturesForAddress`) ran on mainnet for the
    first time; it also met another party's transaction with truncated logs and logged one
    error for it.
  - Not run inside a node on mainnet: a cancel that shows less left than the client held, a
    fill of an order found at `connect`, and a fill in a transaction whose logs are
    truncated.
- Live on Solana mainnet on 2026-12-09, at commit `5ebd214`, against that program, without a
  fill.
  - Through the client (`drv-exec-live`): a FOK order denied locally; an IOC that cannot
    match, canceled at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled; `rest-cancel` and
    `rest-mass-cancel`: a post-only bid 500 basis points under the best bid each, accepted,
    one cancelled by the strategy's `cancel_order` and one by its mass cancel, nothing left
    resting.
  - The wallet's token balances were the same before and after.

## 0.2.1 (2026-12-09)

A resting order has run inside a Nautilus node on mainnet. The `drv-node` example gains the
two commands that did it, and the README no longer says not to rest an order from a strategy.
The library's behaviour does not change; `common::resting` is new public API.

### Added

- **`drv-node rest-cancel` and `rest-touch`: the example's strategy rests an order inside a
  `LiveNode` at its default config.** `rest-cancel` submits a LIMIT GTC post-only bid of the
  minimum quantity under the best bid (`--below-bps`, default 500, 200 to 800), floored to the
  venue's price step, and calls `cancel_order` on its `OrderAccepted`; it passes on
  `Submitted`, `Accepted`, (`Updated`), `Canceled` with nothing filled. `rest-touch` rests the
  same bid at the best bid, waits `--wait-secs` (default 120, 1 to 3600) from its
  `OrderAccepted` for a fill, and cancels what is left; it passes when each `OrderFilled` is a
  maker fill at the order's price, the order ends `FILLED` or `CANCELED`, and the fills sum to
  the node's `filled_qty`. It prints each fill's quantity, liquidity side, commission and
  `reconciliation` flag. Both send nothing when the node holds an open order on the
  instrument or the free quote balance in the node's account does not cover the order, or is
  not known. A fill that reaches the strategy with no liquidity side, inferred by the node
  from a status report, fails `rest-touch`. Each wait after the order is sent is bounded by
  the strategy's own timer; a wait for the order's `OrderAccepted` or for its cancel's answer
  that ends with the order open sends one `cancel_all_orders` of the instrument, which cancels
  every order the wallet has resting on it, and a failed run prints the venue order id with
  the `drv-spot-order cancel` command that removes it. The
  price step, the bid and the two flags' bounds are in `common::resting`, which `drv-exec-live`
  uses too.

### Documentation

- **The README's status row and Execution section state the node run**, and the sentence "Do
  not rest an order from a strategy on this version" goes. The two gaps inside a node that
  `tests/node_resting.rs` pins stay as they are stated there.

### Verified

- 445 tests (`cargo test --locked`), after the format check and the lint, on Rust 1.100.0.
- Read on 2026-12-09, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- The two commands ran on Solana mainnet on 2026-12-09 at commit `a795311`, in a `LiveNode`
  at its default configuration, a bid of 0.02 SOL each.
  - `rest-cancel`: 500 basis points under the best bid; `Submitted`, `Accepted` 0.93 s
    later, cancelled by the strategy on that event, `Canceled` 0.98 s after; nothing filled.
  - `rest-touch`: at the best bid, 61.92. Another trader's transaction filled 0.002023291 of
    it 17 s after its acceptance, and the venue removed what was left, a remainder under its
    minimum order, in that same transaction. The strategy got one `OrderFilled` (maker,
    trade id ending in `-M`, a rebate of 0.000001 USDC as a negative commission,
    `reconciliation = false`), then one `OrderCanceled`; it sent no cancel. The node's order
    ended `CANCELED` with 0.002023291 filled.
  - The wallet moved by what the fill states, and nothing rested after either run. Three
    transactions landed, at 5,400 lamports each.
  - Not run on mainnet: a whole fill inside a node, a partial fill that then rests, a fill
    the notification misses, a cancel that shows less left than the client held, a mass
    cancel, and a fill of an order found at `connect`.
- Live on Solana mainnet on 2026-12-09, at commit `7af7aed`, against that program, without a
  fill.
  - Through the client (`drv-exec-live`): a FOK order denied locally; an IOC that cannot
    match, canceled at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled; `rest-cancel`: a post-only bid
    500 basis points under the best bid, accepted and cancelled by the strategy, nothing left
    resting.
  - The wallet's token balances were the same before and after.

## 0.2.0 (2026-12-09)

Resting orders: a `LIMIT` + `GTC` order is sent and rests, a cancel is a transaction, a fill of
a resting order by another trader's order is reported, the order status reports state the
client's table of resting orders, and a client that connects reads the orders the wallet has
resting. They have run on Solana mainnet through the client, and not inside a node (Verified,
below). An IOC is sent and resolved as in 0.1.3, under a new form of venue order id: with
`memo_tag` unset, the signed bytes of the golden transactions are identical.

### Added

- **A `LIMIT` + `GTC` order rests.** It is sent with `ioc = 0`, post-only as the venue's
  `MakerOnly` order type; post-only on any other order is still denied. Its transaction gives
  `OrderAccepted`, an `OrderFilled` for each fill it took on the way in, and no terminal event
  for what rests. When the venue placed it at another price than the one sent (a price off
  the tick, a post-only price that would have traded), `OrderUpdated` carries that price.
- **`cancel_order`, `batch_cancel_orders` and `cancel_all_orders` send transactions.** A
  cancel of an order this client rested is one `SpotOrderCancel`: `OrderCanceled` once its
  transaction reports it, or the order's `CANCELED` status report (below, "A cancel's report
  is read"). `cancel_all_orders` with no side is one `SpotMassCancel` for the
  instrument; with a side, one cancel per order of that side. A cancel that names nothing
  this client rested is `OrderCancelDenied(DERIVERSE_NOT_RESTING)`, with nothing sent. One
  the venue refuses because the order no longer rests (its errors 175 and 212) is
  `OrderCancelRejected(DERIVERSE_NOT_RESTING)`; one whose transaction expires is
  `OrderCancelRejected(DERIVERSE_EXPIRED)`, and the order still rests.
- **A cancel read before the submit of an order it took off the book.** Each transaction is
  confirmed by its own poll, so a mass cancel's reports can be applied before those of a
  submit that landed ahead of it. That order is `OrderAccepted`, then `OrderCanceled`, when
  its submit is applied, and is not kept as resting.
- **A fill of a resting order inside this client's own transaction** (its own order matched
  against it) is an `OrderFilled` of the resting order: maker, the trade id ending in `-M`,
  the venue's rebate as a negative commission.
- **`execution::apply`** maps one landed transaction's reports to these events and moves the
  table of resting orders (`OrderTable`). It replaces `map_ioc_logs`.
- **A fill of a resting order by another trader's transaction is reported.** The execution
  client opens a websocket of its own and subscribes to the logs that mention the venue
  program. A notification that holds a fill or a revoke of one of its orders names a
  signature; the client reads that transaction (up to three reads, one poll interval apart)
  and applies it: `OrderFilled`, maker, the trade id ending in `-M`, the rebate as a negative
  commission; `OrderCanceled` for an order the program took off the book. A notification's
  own lines are never applied.
- **The order accounts are read every `order_state_interval_secs`** (new on the execution
  config, default 5; 0 is read as 1): one `getMultipleAccounts` per instrument with a resting
  order or an orders row. Each read is compared, one interval later, with the client's table
  as of the read's place in the instrument's report sequence. When they differ the client
  reads the instrument account's newest signatures (one page, 1,000 at most) and applies the
  transactions it has not applied; when they still differ, or the page does not reach back
  far enough, it takes the read: the order's `OrderStatusReport` states what remains, and the
  node books the difference as one fill at the order's price, with no commission. An order
  the read no longer holds, with no report of its leaving read, is dropped with one error
  and no event.
- **A cancel's report is read for what it left of the order.** The venue's cancel, mass-cancel
  and revoke reports each carry what remained of the order when it left the book. When that
  is less than the client held, a fill came before that the client had not read: the order's
  `OrderStatusReport`, `CANCELED` with that fill in its filled quantity, is sent in place of
  `OrderCanceled`, and the node books the fill from it. The fill's own transaction, read
  later, changes nothing. The same holds for an order cancelled before its own submit was
  read. A report that left more than the client held is one error, and `OrderCanceled`.
  A cancel or mass cancel of this client's can also take off an order the node holds open
  and the client's table does not (one whose submit could not be read whole, say). The client
  held nothing of it to compare, so that order's report is always sent: `CANCELED`, its
  filled quantity the order's quantity less what the cancel's report left, and the node
  books what it has not. A report that left more than the order's quantity is one error,
  and `OrderCanceled`.
- **A read of the order accounts from behind the last settled one is dropped**, with one
  warning: an endpoint whose backends differ in height can answer one. The client's view of an
  instrument never moves back.
- **`connect` reads the wallet's resting orders.** With no resting order known, the orders the
  read finds are the client's table: a restarted client can cancel them, and reports them.
  The orders of an instrument on which a submit of this client is still in flight (a client
  disconnected and connected again within one process) are left out: that submit's own
  transaction makes its order known, and the next read but one takes the others.
  While they are left out, at `connect` and at each later read, one warning names the
  instrument and how many: the client cannot cancel them meanwhile, and a fill of one that
  leaves the book first is not reported.
  A read that fails is `connect`'s error.
- **The order status reports state the table.** `generate_order_status_reports` is one report
  per resting order of the command's instrument, else per resting order;
  `generate_order_status_report` is the one the venue order id names, else the cached order's.
  Neither reads the endpoint, and both are an error while the client is not connected.
- **Two operator commands that rest an order: `drv-exec-live rest-cancel` and `rest-touch`.**
  `rest-cancel` rests a post-only bid of the
  minimum quantity under the best bid (`--below-bps`, default 500, 200 to 800) on the venue's
  price step, checks the client's order status reports and the venue, connects a new client as
  a restarted process would, and cancels the order from it. No fill is intended, and a fill
  fails the run; a bid the venue's price band refuses is rejected before it lands, and the run
  fails with nothing resting. `rest-touch` rests the same bid at the best bid, waits
  `--wait-secs` (default 120) for a maker fill, and cancels what is left. A fill counts as the
  client stated it, by `OrderFilled` or by a status report of the order, and the verdict says
  which (`fill_form`); a wallet that moved by more than the client stated is `a fill the client
  did not report`. `sell-back` sells what `rest-touch` bought when the whole 0.02 was filled; a
  smaller fill is under the venue's minimum and stays in the wallet (`sell_back` in the
  verdict). Both refuse, with nothing sent, when the wallet has an order resting, the book is
  one-sided, or the free quote balance does not cover the order. A run that fails after its
  order is sent asks for one mass cancel through a new client, and its verdict names what
  still rests and the `drv-spot-order cancel` command that removes each order.
- **Tests of resting orders inside a `LiveNode`** (`tests/node_resting.rs`): an order that
  rests, is filled as maker and is cancelled; an order found at `connect`, and one a read
  adopts, each one external order of the node with its fill counted once; a cancel that
  carries a missed fill; `OrderFilled` events and later status reports of one order, sent
  while the node's clients connect, each fill booked once, with the startup reconciliation on
  and off. They also pin two gaps as the node has them: an order whose entry is dropped with
  no event stays `ACCEPTED` and its cancel is denied; and a node that filters unclaimed
  external orders books nothing for an order it does not hold.
- **`generate_fill_reports` serves the newest 10,000 fills** (`FILL_REPORTS_MAX`). The client
  kept one fill report per `OrderFilled` for as long as it lived; it now drops the oldest
  past that count.
- **A status report carries the fills the client sent of its order.** Every
  `OrderStatusReport` the client sends goes out as `ExecutionReport::OrderWithFills`, with the
  fill report of each `OrderFilled` it emitted under that venue order id, oldest first; with
  none, as `ExecutionReport::Order`. A node books a fill once by its trade id, whichever of the
  event and the report it handles first. While its clients connect, a node handles a client's
  reports before the order events sent ahead of them: such a fill is booked from the report and
  reaches the strategy flagged `reconciliation = true`. A fill the 10,000-fill record has
  dropped is in no later report, and is counted twice when a report overtakes it.
  `drv-exec-live` reads such a report as the one report it is and does not count its fills
  again. A program that reads the client's reports itself, outside a node, takes both shapes:
  one that matches `ExecutionReport::Order` only no longer sees the report of an order with a
  recorded fill.
- **`register_external_order`.** The client records the order a node registers under a
  resting order's venue order id, and that order's events name it from then on. A resting
  order with no order of the node's (one found at `connect`, or by a read) has its
  `OrderStatusReport` sent in place of each event, until the node registers one.
- **`DeriverseExecClientConfig::subscription_client()`**, the websocket client of `ws_url`,
  keyed when `ws_url` is set; **`LogsNotification.err`**, the transaction's own error.

- **`memo_tag` on the execution config, off by default.** With it set, every transaction the
  crate builds carries one SPL Memo instruction after the venue instruction: no account, the
  text `drv-nt/<crate version>`. It names the software that built the transaction and nothing
  else.
- **The `SpotMassCancel` instruction** (`TxBuilder::spot_mass_cancel_ix`), byte-identical to
  the kit's, as an instruction and as a signed transaction.
- **A client's resting orders read from the instrument's order accounts**
  (`decode::spot::client_orders`): the walk from the client's row along its own list, checked
  against a mainnet read of instrument 0 (the book's best bid and ask, the row's own total,
  and the stale entries the walk must not read).
- **Four more reports decoded** (a revoke, the two of a mass cancel, a swap's head), and
  `decode::logs::decode_reports`, which gives each report of a transaction the instrument it
  belongs to.
- **Two RPC reads:** `getMultipleAccounts` (the accounts in the order asked, at the reply's
  one slot) and one page of `getSignaturesForAddress`.

### Changed

- **Two spot instrument IDs change.** `MINTEs9v-USDC.DERIVERSE` becomes
  `USDT-USDC.DERIVERSE`, and `MINTcbbt-USDC.DERIVERSE` becomes
  `cbBTC-USDC.DERIVERSE`. Strategies subscribed to the old IDs must use the new ones.
- **The execution client opens a websocket**, to `ws_url` or the default endpoint, and keeps a
  program-wide log subscription on it while connected; `drv-exec-live` and the `drv-node`
  example do so with it. Both took `--ws-url` before and did not use it: with
  `--api-key-file`, the key now goes to the `--ws-url` endpoint's handshake as well as to
  `--rpc-url`, and with `--ws-url` left out the subscription runs on the default endpoint
  without the key. The `endpoints:` line says which. With one order resting and nothing happening it makes 16 HTTP calls
  a minute at the defaults (12 `getMultipleAccounts`, 4 `getAccountInfo`); each fill named by
  a notification adds one `getTransaction` and one account-state read.
- **`endpoints()` of the execution config names the websocket.** The first line `drv-setup`,
  `drv-spot-order` and `drv-exec-live` print, and the `run` line of `drv-exec-live`'s output
  file, read `endpoints: rpc <host> (…), ws <host> (…)`; they read `endpoints: rpc <host>
  (…)`. A `--ws-url` that is no `ws` or `wss` URL is now refused by these three tools.
- **A report is read only inside an invocation of the venue program.** A `Program data: `
  line that another program emits is no longer decoded as a report: in a sample of 598
  mainnet transactions, five such lines read as cancels. `decode::logs::decode_reports` takes
  the program id, `decode::logs::venue_lines` gives the venue program's lines, and
  `drv-exec-live` and `drv-spot-order` read their own transaction through it.
- **`cancel_all_orders` targets every resting order of the instrument**, whether or not the
  node holds an order for it.
- **A transaction is applied once, by its signature**, whichever of its poll, a notification
  and a signature page brings it.
- **The venue order id is `<instrument id>-<order id>`** (it was the order id alone), on every
  order event and fill report, an IOC's included: `0-17782742` for order 17782742 of
  instrument 0. Code that reads the id as a number must read the part after the dash.
- **A node must leave `submission_recovery_policy` at `RetainUnresolved`**, its default: the
  execution factory now tells the node so (`requires_order_retention_on_command_timeout`),
  and a node configured `ResolveLocally` does not build with this client.
- **Reasons a strategy may match on.** `modify_order` is refused with `DERIVERSE_NO_MODIFY`
  and a cancel of nothing resting with `DERIVERSE_NOT_RESTING`; both were
  `DERIVERSE_NOTHING_RESTS`, which is gone. `cancel_all_orders` with nothing resting emits
  nothing (it emitted one denial per open order of the cache). An order on an instrument the
  node's cache holds as anything but a currency pair is denied as `VALIDATION_FAILED: not a
  spot instrument` (the check read one perpetual type only, and said `perpetual instruments
  are not tradable`).
- **A LIMIT order's price reaches the wire by integer arithmetic.** It went through a float,
  which holds no odd raw price above 2^53 (a price of about 9,007,199 at nine decimals).
- **Two operator commands whose local-denial step would now rest an order.**
  `drv-exec-live ioc-nomatch` submits a LIMIT FOK for that step (it was a LIMIT GTC), and the
  `drv-node post-only` example submits its post-only order as an IOC (it was GTC).
- **`getTransaction` asks for transaction version 1** (it asked for 0), so the endpoint
  answers for a version-1 transaction instead of refusing it (`-32015`). The crate's own
  transactions are version 0 and are read as before. `SolanaRpc::get_transaction` now returns
  the transaction's own error beside its slot and logs.
- **For code that builds on this crate's types:** `SolanaRpc` has two more required methods
  and a new return type for `get_transaction`; `TxBuilder` and `DeriverseExecClientConfig`
  each have one more public field (`memo_tag`). `execution::map_ioc_logs`, `IocOutcome`,
  `IocCtx` and `TakerFill` are gone (`apply`, `Applied`, `InstrCtx` and `Fill` take their
  place); `SpotState` has one more public field (`client_id`);
  `TxBuilder::new_spot_order_ix_raw` takes the raw price before the raw quantity.
  `DeriverseExecClientConfig` has one more public field (`order_state_interval_secs`) and
  `LogsNotification` one (`err`); `decode_reports` and `execution::apply` take the program
  id; `execution::read_spot_state` no longer takes an instrument filter;
  `DERIVERSE_RESTING_ORDERS` is gone.
- The golden fixtures are regenerated with kit `1.0.77`: every existing one is byte-identical.

### Documentation

- **The spec defines resting orders** (`LIMIT` + `GTC`, post-only, cancel, mass cancel, and
  how a fill of a resting order reaches the node).
- **The expiry-proof bound was short by one poll interval.** It is `≤ 398 800 ms` at the
  defaults, not `398 300`: the read that records the proof's slot and the searched read past
  the margin each wait for a poll. This corrects the spec released with 0.1.3; no code
  changes, and `drv-exec-live`'s 420 s wait is longer than both.
- **The spec states four behaviours of the code it had left open or misstated:** a
  `CurrencyPair` is built with no quantity, notional or price limit; a currency code
  registered once keeps its precision for every token that resolves to it;
  `drv-spot-order cancel` keeps no ledger entry; and a cancel's `no cancel report` rejection
  brings no account read of its own. One invariant no longer contradicts the section it
  cites (a later `connect` with an empty table), and two sentences that restated another are
  cut. The README's sentence on an instrument's first quote says when it is the socket's. No
  behaviour changes.

### Verified

- 437 tests (`cargo test --locked`), after the format check and the lint, on Rust 1.100.0.
- Read on 2026-12-09, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- Resting orders ran on Solana mainnet on 2026-12-09 at commit `caea721`, the commit before
  a status report was given its order's recorded fills, through the client
  (`drv-exec-live`), 0.02 SOL an order.
  - `rest-cancel`: a post-only bid 500 basis points under the best bid was accepted and
    rested; a new client read it back at `connect` and cancelled it, and the cancel came back
    as the order's `CANCELED` status report.
  - `rest-touch`: two bids at the best bid rested for 120 s and for 900 s with no fill, and
    were cancelled as `OrderCanceled`. A third was filled whole by another trader's
    transaction eleven slots after it was placed: one `OrderFilled`, maker, 0.02 at 60.555,
    the venue's rebate as a commission of −0.000013 USDC, 1.97 s after the acceptance. No
    cancel was sent.
  - `sell-back` sold the 0.02 as taker. The wallet ended with the SOL it started with; eight
    transactions landed, at 5,400 lamports each.
  - Not run on mainnet: a partial fill that then rests, a fill the notification misses, a
    cancel that shows less left than the client held, a mass cancel, a fill of an order found
    at `connect`, and a resting order inside a `LiveNode`.
- Live on Solana mainnet on 2026-12-09, at commit `77d7d89`, against that program, without a
  fill. It is the first run of the code in which a status report carries its order's fills;
  with no fill, every report in it went out plain.
  - Through the client (`drv-exec-live`): a FOK order denied locally; an IOC that cannot
    match, canceled at no cost; `rest-cancel`: a post-only bid 500 basis points under the
    best bid, accepted 0.94 s after its submit, read back by a new client and cancelled by
    it, the cancel answered 0.92 s after it was sent, nothing left resting.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled.
  - The wallet's token balances were the same before and after; the two transactions of
    `rest-cancel` cost 10,800 lamports in fees.

## 0.1.3 (2026-12-06)

The crate moves to NautilusTrader's Rust crates `0.69.0` (`2.0.0rc10`) and Rust 1.100.0, and
three configuration values are refused when a client is built: a slippage bound that prices
a MARKET sell at zero or below, a zero HTTP timeout, and a reconcile interval past the
clock's range. No line of the library changed for the move; what `0.69.0` itself changes
around the client is listed below. Which orders are sent and how they are built does not
change: the signed bytes of the golden transactions are identical to 0.1.2's.

### Changed

- **Builds on NautilusTrader's Rust crates `0.69.0` (`2.0.0rc10`) and Rust 1.100.0**, from
  `0.68.0` and 1.99.1. A project that depends on this crate must resolve the `nautilus-*`
  crates to `0.69.0`. No line of the library changed. `0.69.0` adds one method with a default
  to the traits the clients and factories implement,
  `ExecutionClientFactory::requires_order_retention_on_command_timeout`, and it is left at
  `false`: the client answers every cancel and modify at once, so no command of its orders
  waits on the venue, and it keeps an unacknowledged order itself
  (`retain_unresolved_submissions`) under either `submission_recovery_policy`. The signed
  bytes of the golden transactions are identical.
- **A redirect to another origin ends the call, and the API key is not sent there.** This is
  `0.69.0`'s HTTP client: it refuses to take a request with a body to another origin, a
  redirect from `https` to `http` included, and every call this crate makes has a body. On
  `0.68.0` the same redirect delivered the request and the key. A test now holds the new
  behaviour: it fails on `0.68.0`, where the other server received both.
- **Two things `0.69.0` changes in the node around the client.** A node's
  `submission_recovery_policy` defaults to `RetainUnresolved` (it was `ResolveLocally`):
  the node keeps every client's unacknowledged order, as this client already had it do for
  its own. And a process holds one `LiveNode` at a time.
- **A send refused with an empty body marked `gzip` rejects its order at once.** A
  `sendTransaction` answered 401, 403 or 429 is refused before any node sees the
  transaction, and its order is rejected. When that answer had `Content-Encoding: gzip` and
  no body, `0.68.0`'s HTTP client failed the request instead of handing over the status:
  the order stayed in flight until its expiry was proven, some minutes later, and was then
  canceled. `0.69.0` hands the response over, and the order is `OrderRejected` at once,
  reason `HTTP 429: ` (or 401, 403). A test holds it; it fails on `0.68.0`. A read answered
  429 that way is now waited out and sent again like any other 429, where on `0.68.0` it
  failed at once (read from the code, not tested).
- **An instrument request that sets `start` or `end` no longer updates the node's cache.**
  `0.69.0`'s data engine treats a request with either bound as historical and does not cache
  its answer (`0.68.0` cached what the answer held). What the answer holds is the same on
  both. The client stamps every definition with the time of its last `connect` and repeats
  the request's bounds, and the engine keeps of a `request_instruments` answer the
  definitions stamped inside them: every instrument when the window contains that time, an
  empty list when it does not (a `start` after the connect, or an `end` before it).
  `request_instrument`, for one instrument, is not trimmed: its definition reaches the
  requester whatever the bounds. A request with neither bound is answered whole and cached
  as before, unless the cache holds a definition with a later `ts_init`. The instruments the
  client publishes at `connect` are cached as before.

### Fixed

- **A `market_slippage_bps` of 10,000 or more builds no execution client.** A MARKET order is
  sent as an IOC limit order priced that many basis points from the top of the book, and at
  10,000 a sell's bound is zero (above it, negative). `DeriverseExecutionClient::new` returns
  an error that names the field and the value, so the factory refuses the configuration too.
  A value below 10,000 prices as before.
- **An `http_timeout_secs` of 0 builds no RPC client.** The data client builds its RPC client
  in `new`, so no data client is built. The execution client builds its own at `connect`, so
  it is built and its `connect` fails. Nautilus's HTTP client ends a request at its deadline:
  at zero every call failed with a timeout, while its request could still reach the endpoint.
- **A `reconcile_interval_secs` past the clock's range builds no data client.** The reconcile
  task's first tick is at now plus the interval; a value such as `u64::MAX` gave that sum no
  value and ended the task by panic before its first read.
  `DeriverseDataClient::new` returns an error that names the field and the value.

### Documentation

- **The spec states five behaviours of the code it had left out or misstated:** an instrument
  over a token outside the registry is skipped; the execution config does not check `ws_url`;
  which ledger entries a reconnect does not poll again; `generate_fill_reports` covers the
  client's life; an argument that begins with `--` is no flag value. Three of its statements
  no longer contradict another (a confirmed transaction whose logs hold only a tag-12 line, a
  read whose top is no quote, the moment the degraded flag moves). No behaviour changes.

### Verified

- 269 tests (`cargo test --locked`), after the format check and the lint, on Rust 1.100.0.
- Read on 2026-12-06, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- Live on Solana mainnet on 2026-12-06, at commit `934bc92`, against that program, without a
  fill. It is the first run of the node on the `0.69.0` crates.
  - Through the client (`drv-exec-live`): a GTC order denied locally; an IOC that cannot
    match, signed, sent and refused by the program (`NoTradeIOC`), canceled 63 ms after its
    submit at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled 109 ms after its submit.
  - The wallet's balances were the same before and after.

## 0.1.2 (2026-12-04)

The venue's models crate moves to its current release, and a zero poll interval no longer
polls without a pause. Which orders are sent and how they are built does not change: the
signed bytes of the golden transactions are identical to 0.1.1's.

### Changed

- **`drv-models` is pinned at `v0.2.84`** (commit `97982ab`, 2026-11-25), from `v0.2.74`.
  Between the two tags the venue added three instructions (89 to 91), two log tags (49, 50),
  an account type (54, which moves two unnumbered account types the adapter does not name)
  and error codes 365 to 367 and 386 to 395; it renamed errors 330 and 332 and removed 361.
  No struct, account type, log tag, mask bit or error code the adapter reads or writes
  differs, and the signed bytes of the golden transactions are identical. A log line with a
  tag the adapter does not decode is skipped, as before.

### Documentation

- **Before a release or a live run, read the venue's `drv-models` tags** newer than the pin
  (CONTRIBUTING). Of the venue's five program upgrades from September to November 2026, two
  had no new tag before them.
- The spec's line citations into the venue's Rust sources hold at `v0.2.84`.

### Fixed

- **`signature_poll_interval_ms = 0` is read as 1.** A zero interval polled a sent
  transaction's status without a wait, one request after another for as long as the
  transaction was pending. Contributed by Beehtrix (#12).

### Verified

- 263 tests (`cargo test --locked`). CI now checks formatting and lint before the build.
- Read on 2026-12-04, as CONTRIBUTING asks: no `drv-models` tag is newer than `v0.2.84`,
  `@deriverse/kit` is at `1.0.77`, and the on-chain program is as the venue last changed it
  at slot 475,835,000 (unchanged since 0.1.0).
- Live on Solana mainnet on 2026-12-04, at commit `8265b7b`, against that program, without a
  fill:
  - Through the client (`drv-exec-live`): a GTC order denied locally; an IOC that cannot
    match, signed, sent and refused by the program (`NoTradeIOC`), canceled 230 ms after its
    submit at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled 168 ms after its submit.
  - The wallet's balances were the same before and after.

  No order was filled in this run. 0.1.0's fills stand for the fill path, which this release
  does not change.
- The commits of this release after `8265b7b` change documentation and the crate's version
  only.

## 0.1.1 (2026-12-02)

Hardening and housekeeping. Which orders are sent and how they are built does not change:
the signed bytes of the golden transactions are identical to 0.1.0's.

### Changed

- **The signer builds on `ed25519-dalek` 3.0.0.** 0.1.0's `ed25519-dalek` 2.2.0 brought in
  `curve25519-dalek` 4.1.3, which RUSTSEC-2026-0620 names (a scalar-multiplication bug in its
  AVX-512 backend). That backend is compiled only on a nightly toolchain, and the adapter
  signs but verifies no signature, so 0.1.0 as built is not affected. The old crate is gone all
  the same.
- **Text the endpoint sends is escaped and bounded** before it enters an error, a reject
  reason or a log line: each control character becomes its escape, and the text is cut at
  16,384 characters (an HTTP error body at 200). A reject reason from an honest node reads as
  it did.
- **`disconnect` ends a websocket session whose peer reads nothing.** A send the socket has
  not taken is given up at the session's end. In 0.1.0 a resubscribe pass that the peer did
  not read held the session open.
- **A plain `http` or `ws` endpoint logs one warning** when a client is built on it.
- `drv-setup init-deposit` refuses an endpoint slot that gives no lookup-table slot (0, or
  one past `u32`) where it wrapped. The `drv-node` example ends with a refusal, not a panic,
  on a price or quantity Nautilus cannot hold.
- Log tags and error messages carry no internal labels: `[log:outside-row-skip]`,
  `[log:shared-currency-code]`, `[log:in-flight-no-ledger-entry]`, `budget cap: …`.

### Documentation

- **What the venue's program refuses, measured** (README, "What the adapter trusts"): 14
  simulated transactions on 2026-12-02, none signed or sent. An account the adapter takes
  from the endpoint as read was replaced by a wrong one, case by case, and the program
  refused every substitution it was shown with an error of its own. The section lists what
  was not measured.
- The spec states what the code does in twelve more places and carries no milestones. The
  argument behind the expiry proof moved to [`spec/expiry-proof.md`](spec/expiry-proof.md).
- [`SECURITY.md`](SECURITY.md), issue and pull-request templates, and how a pull request
  lands ([`CONTRIBUTING.md`](CONTRIBUTING.md)).
- CI checks the lockfile against the RustSec advisory database.

### Verified

- 262 tests (`cargo test --locked`), among them the three golden signed transactions, whose
  bytes the new signer reproduces.
- Live on Solana mainnet on 2026-12-02, at commit `9da3325`, against the on-chain program as
  the venue last changed it at slot 475,835,000 (unchanged since 0.1.0), without a fill:
  - Through the client (`drv-exec-live`): a GTC order denied locally; an IOC that cannot
    match, signed, sent and refused by the program (`NoTradeIOC`), canceled 138 ms after its
    submit at no cost.
  - Through a `LiveNode` at its default configuration (`drv-node`): a post-only order denied
    in `on_order_denied`; an IOC that cannot match, canceled 130 ms after its submit.
  - The wallet's balances were the same before and after.

  No order was filled in this run. 0.1.0's fills stand for the fill path, which this release
  does not change.
- The commits of this release after `9da3325` change documentation and the crate's version
  number. No source file reads the version.

### Known limits

As 0.1.0's, in the README. One is stated more exactly there: a far-future slot, named in an
account notification or in a snapshot read, makes every later quote and snapshot of that
instrument look stale, and the health flag does not see it.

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
