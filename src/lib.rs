//! Bespoke Nautilus Trader venue adapter for **Deriverse** — a fully
//! on-chain CLOB on Solana. There is no gateway: market data is Solana RPC
//! `accountSubscribe` on the instrument account, every order/cancel is a
//! signed v0 transaction, and fills are decoded from transaction logs: an
//! order's own transaction, confirmed by signature polling, and for a
//! resting order the transaction that filled it (spec §1.1, §1.9). "spec"
//! in this crate's comments is `spec/deriverse-adapter.md`.
//!
//! The transport substrate (`rpc/`, `decode/`, `tx/`) and the data client,
//! live-validated on mainnet spot; `execution`, the spot execution client:
//! IOC orders, and resting LIMIT orders with their cancel and their fill
//! path (spec §1.4, §1.8, §1.9, §2.4). No perp execution and no Python
//! layer (spec §7).

pub mod common;
pub mod config;
pub mod data;
pub mod decode;
pub mod execution;
pub mod factories;
pub mod rpc;
pub mod tx;
