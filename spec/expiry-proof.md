# The expiry proof: why it holds

Supporting note to [`deriverse-adapter.md`](deriverse-adapter.md) §1.6 step 7,
Invariant 5 and `ROOTING_MARGIN_SLOTS`. The spec states the rule; this note
holds the argument and the measurements behind it.

## The argument

The proof reads at the execution client's `commitment`, `confirmed` or
`finalized` (spec §2.1), one level with the root (agave v4.4.2
`core/src/commitment_service.rs:184-205`,
`votor/src/event_handler.rs:927-990`): the height proof is read on a finalized
bank, and every block ≤ `last_valid_block_height` is final when `slot_A` is
recorded.

Residual assumption: the answering node, at processed slot
≥ `slot_A + ROOTING_MARGIN_SLOTS`, has itself rooted through `slot_A`. Its
searched read (`rpc/src/rpc.rs:1687-1750`) then finds a landed transaction.

The slot gate is the client's own comparison. `getSignatureStatuses`'
`minContextSlot` is refused below the minimum by one mainnet endpoint and
ignored by another at the same agave version.

## The margin

`ROOTING_MARGIN_SLOTS` is 512 slots: about 110 s at the 214 ms slot measured
on mainnet on 2026-11-30. A node's root trailed its tip by 1 to 2 slots in the
same measurement.
