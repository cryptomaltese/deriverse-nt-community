//! Symbol grammar (spec §1.8): `Symbol` = `{ASSET}-{CRNCY}` for spot
//! (mainnet instr_id 0 ⇒ `WSOL-USDC`), `{ASSET}-{CRNCY}-PERP` for perps;
//! `InstrumentId` = `{symbol}.DERIVERSE`.
//!
//! The on-chain token registry (`TokenState`) carries mint + decimals but NO
//! ticker; tickers resolve through this curated mint→ticker table (WSOL,
//! USDC, USDT and cbBTC), falling back to `MINT` plus the mint's first four
//! characters. The venue directory drops every instrument whose symbol
//! another instrument also builds (`resolve_directory`).

use nautilus_model::enums::CurrencyType;
use nautilus_model::types::Currency;

use crate::common::consts::{CBBTC_MINT, USDC_MINT, USDT_MINT, WSOL_MINT};

/// Curated mint → ticker table, `MINT{first four characters}` outside it.
#[must_use]
pub fn ticker_for_mint(mint: &str) -> String {
    match mint {
        WSOL_MINT => "WSOL".to_string(),
        USDC_MINT => "USDC".to_string(),
        USDT_MINT => "USDT".to_string(),
        CBBTC_MINT => "cbBTC".to_string(),
        other => format!("MINT{}", &other[..other.len().min(4)]),
    }
}

/// `{ASSET}-{CRNCY}` spot symbol.
#[must_use]
pub fn spot_symbol(asset_ticker: &str, crncy_ticker: &str) -> String {
    format!("{asset_ticker}-{crncy_ticker}")
}

/// `{ASSET}-{CRNCY}-PERP` perp symbol (no caller yet; grammar owned here).
#[must_use]
pub fn perp_symbol(asset_ticker: &str, crncy_ticker: &str) -> String {
    format!("{asset_ticker}-{crncy_ticker}-PERP")
}

/// A ticker's `Currency` (spec §1.8, §4 `instrument provider`): an NT
/// built-in wins (e.g. USDC at precision 8) regardless of `decimals`;
/// otherwise the currency registers at `decimals.min(9)` (NT's fixed-point
/// precision limit — WSOL at 9; NT ships no WSOL built-in).
pub fn token_currency(ticker: &str, decimals: u32) -> Currency {
    Currency::try_from_str(ticker).unwrap_or_else(|| {
        let precision = decimals.min(9) as u8;
        let currency = Currency::new(ticker, precision, 0, ticker, CurrencyType::Crypto);
        if let Err(e) = Currency::register(currency, false) {
            log::error!("failed to register currency '{ticker}': {e}");
        }
        currency
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_mints_resolve() {
        assert_eq!(ticker_for_mint(WSOL_MINT), "WSOL");
        assert_eq!(ticker_for_mint(USDC_MINT), "USDC");
        assert_eq!(ticker_for_mint(USDT_MINT), "USDT");
        assert_eq!(ticker_for_mint(CBBTC_MINT), "cbBTC");
    }

    #[test]
    fn unknown_mint_falls_back_deterministically() {
        assert_eq!(ticker_for_mint("AbCdEfGh1234"), "MINTAbCd");
    }

    #[test]
    fn grammar_matches_spec() {
        assert_eq!(spot_symbol("WSOL", "USDC"), "WSOL-USDC");
        assert_eq!(perp_symbol("WSOL", "USDC"), "WSOL-USDC-PERP");
    }

    #[test]
    fn token_currency_registers_unknown_ticker_at_token_decimals() {
        let c = token_currency("MINTzz", 9);
        assert_eq!(c.precision, 9);
    }

    #[test]
    fn wsol_currency_precision_is_9() {
        // NT ships no WSOL built-in: registers at the token's own decimals.
        let c = token_currency("WSOL", 9);
        assert_eq!(c.precision, 9);
    }

    #[test]
    fn builtin_usdc_keeps_precision_8() {
        // The NT built-in wins regardless of the token registry's decimals.
        let c = token_currency("USDC", 6);
        assert_eq!(c.precision, 8);
    }

    #[test]
    fn usdt_keeps_builtin_currency() {
        let builtin = Currency::try_from_str("USDT").expect("Nautilus built-in USDT");
        let currency = token_currency(&ticker_for_mint(USDT_MINT), 6);
        assert_eq!(currency.code, builtin.code);
        assert_eq!(currency.precision, builtin.precision);
    }

    #[test]
    fn cbbtc_registers_at_token_decimals() {
        let currency = token_currency(&ticker_for_mint(CBBTC_MINT), 8);
        assert_eq!(currency.code.as_str(), "cbBTC");
        assert_eq!(currency.precision, 8);
        let registered = Currency::try_from_str("cbBTC").expect("registered cbBTC");
        assert_eq!(registered.precision, 8);
    }
}
