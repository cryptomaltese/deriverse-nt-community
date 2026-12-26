//! PDA derivations + venue directory (port of kit `account-helpers.ts` +
//! `engine/utils.ts`).
//!
//! TRANSPOSITION TRAP (spec §1.4): PDA seed buffers are
//! [u32-LE VERSION, u32-LE TAG] — version FIRST — while the on-wire account
//! discriminator (and the getProgramAccounts memcmp) is
//! [u32-LE TAG, u32-LE VERSION]. Both orders appear below, each with its
//! kit line cited; the PDA goldens (fixture) pin the seed order, the live
//! discovery pins the memcmp order.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use solana_pubkey::Pubkey;
use tokio::time::Instant;

use crate::common::consts::{
    ADDRESS_LOOKUP_TABLE_PROGRAM, ASSOCIATED_TOKEN_PROGRAM, DRVS_AUTHORITY_SEED, INSTR_SNAPSHOT_LEN,
};
use crate::common::enums::Commitment;
use crate::common::symbol::{spot_symbol, ticker_for_mint};
use crate::decode::instr::decode_instr_account;
use crate::decode::token::{decode_token_state, token_decimals, token_is_2022};
use crate::rpc::SolanaRpc;
use crate::tx::build::ResolvedLut;
// At the pinned tag v0.2.84 the enum lives under the
// `account_type` submodule, not directly in `types` (types.rs:77/:118).
use drv_models::state::types::account_type::AccountType;

/// kit `engine/index.ts:521` — seeds ['ndxnt'].
#[must_use]
pub fn derive_drvs_authority(program_id: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[DRVS_AUTHORITY_SEED], program_id).0
}

/// kit `account-helpers.ts::getAccountByTag` — seeds [version_le ++ tag_le,
/// drvs_authority].
#[must_use]
pub fn account_by_tag(
    program_id: &Pubkey,
    version: u32,
    tag: u32,
    drvs_authority: &Pubkey,
) -> Pubkey {
    let mut buf = [0u8; 8];
    buf[..4].copy_from_slice(&version.to_le_bytes());
    buf[4..].copy_from_slice(&tag.to_le_bytes());
    Pubkey::find_program_address(&[&buf, drvs_authority.as_ref()], program_id).0
}

/// kit `account-helpers.ts::getInstrAccountByTag` — seeds
/// [version_le ++ tag_le ++ asset_le ++ crncy_le, drvs_authority].
#[must_use]
pub fn instr_account_by_tag(
    program_id: &Pubkey,
    version: u32,
    tag: u32,
    asset_token_id: u32,
    crncy_token_id: u32,
    drvs_authority: &Pubkey,
) -> Pubkey {
    let mut buf = [0u8; 16];
    buf[..4].copy_from_slice(&version.to_le_bytes());
    buf[4..8].copy_from_slice(&tag.to_le_bytes());
    buf[8..12].copy_from_slice(&asset_token_id.to_le_bytes());
    buf[12..].copy_from_slice(&crncy_token_id.to_le_bytes());
    Pubkey::find_program_address(&[&buf, drvs_authority.as_ref()], program_id).0
}

/// Instrument `meta`'s `SpotClientInfos` account (`AccountType` 12), the
/// last account of both spot order contexts (`tx/build.rs`; kit
/// `client-queries.ts:162–166`).
#[must_use]
pub fn spot_client_infos_address(dir: &VenueDirectory, meta: &InstrMeta) -> Pubkey {
    instr_account_by_tag(
        &dir.program_id,
        dir.version,
        AccountType::SpotClientInfos as u32,
        meta.asset_token_id,
        meta.crncy_token_id,
        &dir.drvs_authority,
    )
}

/// Instrument `meta`'s `SpotBidOrders`, `SpotAskOrders` and `SpotLines`
/// accounts (`AccountType` 16, 17, 18), in that order: what the order-state
/// read walks a client's resting orders through (spec §1.8).
#[must_use]
pub fn spot_order_accounts(dir: &VenueDirectory, meta: &InstrMeta) -> [Pubkey; 3] {
    [
        AccountType::SpotBidOrders,
        AccountType::SpotAskOrders,
        AccountType::SpotLines,
    ]
    .map(|tag| {
        instr_account_by_tag(
            &dir.program_id,
            dir.version,
            tag as u32,
            meta.asset_token_id,
            meta.crncy_token_id,
            &dir.drvs_authority,
        )
    })
}

/// kit `account-helpers.ts:174–180` (findClientPrimaryAccount /
/// findClientCommunityAccount) — seeds [version_le ++ tag_le, SIGNER]
/// (signer, not drvs_authority).
#[must_use]
pub fn client_account(program_id: &Pubkey, version: u32, tag: u32, signer: &Pubkey) -> Pubkey {
    let mut buf = [0u8; 8];
    buf[..4].copy_from_slice(&version.to_le_bytes());
    buf[4..].copy_from_slice(&tag.to_le_bytes());
    Pubkey::find_program_address(&[&buf, signer.as_ref()], program_id).0
}

/// kit `account-helpers.ts::getTokenAccount` — seed = the 32 mint bytes with
/// the version written LE at offset 28, plus drvs_authority.
#[must_use]
pub fn program_token_account(
    program_id: &Pubkey,
    version: u32,
    mint: &Pubkey,
    drvs_authority: &Pubkey,
) -> Pubkey {
    let mut seed = mint.to_bytes();
    seed[28..32].copy_from_slice(&version.to_le_bytes());
    Pubkey::find_program_address(&[&seed, drvs_authority.as_ref()], program_id).0
}

/// kit `engine/utils.ts::findAssociatedTokenAddress`.
#[must_use]
pub fn associated_token_address(owner: &Pubkey, token_program: &Pubkey, mint: &Pubkey) -> Pubkey {
    let ata_program = Pubkey::from_str(ASSOCIATED_TOKEN_PROGRAM).expect("ata program id");
    Pubkey::find_program_address(
        &[owner.as_ref(), token_program.as_ref(), mint.as_ref()],
        &ata_program,
    )
    .0
}

/// kit `engine/utils.ts::getLookupTableAddress` — seeds [authority,
/// slot i64 LE] on the Address Lookup Table program.
#[must_use]
pub fn lookup_table_address(authority: &Pubkey, slot: u64) -> Pubkey {
    let alt_program = Pubkey::from_str(ADDRESS_LOOKUP_TABLE_PROGRAM).expect("alt program id");
    Pubkey::find_program_address(&[authority.as_ref(), &slot.to_le_bytes()], &alt_program).0
}

/// getProgramAccounts memcmp bytes at offset 0: TAG then VERSION (kit
/// `account-helpers.ts::findAccountsByTag` — the discriminator order, i.e.
/// the transpose of the PDA seed order).
#[must_use]
pub fn discriminator_memcmp_base58(tag: u32, version: u32) -> String {
    let mut buf = [0u8; 8];
    buf[..4].copy_from_slice(&tag.to_le_bytes());
    buf[4..].copy_from_slice(&version.to_le_bytes());
    bs58::encode(buf).into_string()
}

#[derive(Clone, Debug)]
pub struct VenueToken {
    pub id: u32,
    pub mint: Pubkey,
    /// `ticker_for_mint` of `mint`.
    pub ticker: String,
    pub vault: Pubkey,
    pub decimals: u32,
    pub token2022: bool,
}

#[derive(Clone, Debug)]
pub struct InstrMeta {
    pub instr_id: u32,
    pub account: Pubkey,
    pub asset_token_id: u32,
    pub crncy_token_id: u32,
    pub asset_decs: u32,
    pub crncy_decs: u32,
    pub maps_address: Pubkey,
    pub lut_address: Pubkey,
}

/// Signer-independent venue facts (data client + bins share this).
#[derive(Clone, Debug)]
pub struct VenueDirectory {
    pub program_id: Pubkey,
    pub version: u32,
    pub drvs_authority: Pubkey,
    pub root_account: Pubkey,
    pub community_account: Pubkey,
    pub tokens: BTreeMap<u32, VenueToken>,
    pub instruments: BTreeMap<u32, InstrMeta>,
}

/// Accounts one `getMultipleAccounts` may ask for (Agave
/// `MAX_MULTIPLE_ACCOUNTS`).
const MAX_MULTIPLE_ACCOUNTS: usize = 100;

/// Live discovery: instrument headers (tag 7, dataSlice = the 2344-byte
/// snapshot region) by one program scan, then the token-registry accounts
/// (tag 4) of the mints those headers name, read at their addresses. An
/// instrument over a token with no registry account, and every instrument
/// whose symbol another instrument also builds, are skipped with a warning.
pub async fn resolve_directory<R: SolanaRpc + ?Sized>(
    rpc: &R,
    program_id: &Pubkey,
    version: u32,
) -> anyhow::Result<VenueDirectory> {
    let drvs_authority = derive_drvs_authority(program_id);
    let root_account = account_by_tag(
        program_id,
        version,
        AccountType::Root as u32,
        &drvs_authority,
    );
    let community_account = account_by_tag(
        program_id,
        version,
        AccountType::Community as u32,
        &drvs_authority,
    );

    let mut headers = Vec::new();
    let mut mints = BTreeSet::new();
    for (pubkey, bytes) in rpc
        .get_program_accounts(
            &discriminator_memcmp_base58(AccountType::Instr as u32, version),
            Some((0, INSTR_SNAPSHOT_LEN as u64)),
        )
        .await?
    {
        let header = decode_instr_account(&bytes, 0, version)?.header;
        mints.insert(header.asset_mint.to_bytes());
        mints.insert(header.crncy_mint.to_bytes());
        headers.push((pubkey, header));
    }

    let registry: Vec<String> = mints
        .into_iter()
        .map(|mint| {
            let mint = Pubkey::new_from_array(mint);
            program_token_account(program_id, version, &mint, &drvs_authority).to_string()
        })
        .collect();
    let mut tokens = BTreeMap::new();
    for addresses in registry.chunks(MAX_MULTIPLE_ACCOUNTS) {
        let (_slot, accounts) = rpc.get_multiple_accounts(addresses).await?;
        for bytes in accounts.into_iter().flatten() {
            let t = decode_token_state(&bytes, version)?;
            // Mint + vault are Pubkey fields on the drv-models struct; read them
            // wire-level (offsets 8 / 40, kit TokenStateModel) for the same
            // field-visibility robustness as decode/token.rs.
            let raw = bytemuck::bytes_of(&t);
            let mint = Pubkey::new_from_array(raw[8..40].try_into()?);
            let vault = Pubkey::new_from_array(raw[40..72].try_into()?);
            let id = u32::from_le_bytes(raw[72..76].try_into()?);
            tokens.insert(
                id,
                VenueToken {
                    id,
                    mint,
                    ticker: ticker_for_mint(&mint.to_string()),
                    vault,
                    decimals: token_decimals(&t),
                    token2022: token_is_2022(&t),
                },
            );
        }
    }

    let mut instruments = BTreeMap::new();
    for (pubkey, h) in headers {
        // instr_id / token ids / decs / addresses: named fields on the Pod
        // header (drv-models instrument.rs).
        let instr_id = u32::from_le_bytes(bytemuck::bytes_of(&h.instr_id)[..4].try_into()?);
        let asset_decs = h.asset_token_decs_count;
        let crncy_decs = h.crncy_token_decs_count;
        let maps_address = Pubkey::new_from_array(h.maps_address.to_bytes());
        let lut_address = Pubkey::new_from_array(h.lut_address.to_bytes());
        if !(tokens.contains_key(&h.asset_token_id) && tokens.contains_key(&h.crncy_token_id)) {
            log::warn!(
                "deriverse: instrument {instr_id} (tokens {}/{}) is over a token outside the \
                 directory: skipped",
                h.asset_token_id,
                h.crncy_token_id
            );
            continue;
        }
        instruments.insert(
            instr_id,
            InstrMeta {
                instr_id,
                account: Pubkey::from_str(&pubkey)?,
                asset_token_id: h.asset_token_id,
                crncy_token_id: h.crncy_token_id,
                asset_decs,
                crncy_decs,
                maps_address,
                lut_address,
            },
        );
    }
    let mut by_symbol: BTreeMap<String, Vec<u32>> = BTreeMap::new();
    for m in instruments.values() {
        let (asset, crncy) = (&tokens[&m.asset_token_id], &tokens[&m.crncy_token_id]);
        by_symbol
            .entry(spot_symbol(&asset.ticker, &crncy.ticker))
            .or_default()
            .push(m.instr_id);
    }
    for (symbol, ids) in by_symbol.into_iter().filter(|(_, ids)| ids.len() > 1) {
        let mints = |i: u32| {
            let m = &instruments[&i];
            format!(
                "{}/{}",
                tokens[&m.asset_token_id].mint, tokens[&m.crncy_token_id].mint
            )
        };
        for &i in &ids {
            let j = *ids.iter().find(|&&j| j != i).expect("two or more ids");
            log::warn!(
                "deriverse: instruments {i} (mints {}) and {j} (mints {}) both build the \
                 symbol {symbol}: {i} skipped",
                mints(i),
                mints(j)
            );
        }
        for i in ids {
            instruments.remove(&i);
        }
    }
    anyhow::ensure!(
        !instruments.is_empty(),
        "venue instrument list came back empty"
    );

    Ok(VenueDirectory {
        program_id: *program_id,
        version,
        drvs_authority,
        root_account,
        community_account,
        tokens,
        instruments,
    })
}

/// How long after its start a directory read serves other connects.
const DIRECTORY_SHARE: Duration = Duration::from_secs(60);

/// Where a client reads the directory from. Two clients share a read when
/// theirs are equal. The key file is its path: its content is not read here.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct DirectorySource {
    pub(crate) rpc_url: String,
    pub(crate) api_key_path: Option<PathBuf>,
    pub(crate) commitment: Commitment,
    pub(crate) program_id: Pubkey,
    pub(crate) version: u32,
}

/// One source's last read and when it started. Held locked through a read:
/// a connect that comes meanwhile waits for it.
type SharedRead = Arc<tokio::sync::Mutex<Option<(Instant, VenueDirectory)>>>;

/// The directory of `source`: the one a connect of this process read from
/// it less than [`DIRECTORY_SHARE`] ago, `read` not polled, else `read`'s.
/// A read that fails is its own connect's `Err` and serves no other.
pub(crate) async fn shared_directory(
    source: DirectorySource,
    read: impl Future<Output = anyhow::Result<VenueDirectory>>,
) -> anyhow::Result<VenueDirectory> {
    static READS: LazyLock<Mutex<HashMap<DirectorySource, SharedRead>>> =
        LazyLock::new(Mutex::default);
    let shared = Arc::clone(
        READS
            .lock()
            .expect("directory reads lock")
            .entry(source)
            .or_default(),
    );
    let mut last = shared.lock().await;
    let now = Instant::now();
    if let Some((started, dir)) = &*last {
        if now.duration_since(*started) < DIRECTORY_SHARE {
            return Ok(dir.clone());
        }
    }
    let dir = read.await?;
    *last = Some((now, dir.clone()));
    Ok(dir)
}

/// Resolve one instrument's address-lookup-table member list live (ALT
/// layout: addresses start at byte 56, 32 B each). No data at the LUT
/// address ⇒ an empty member list (uncompressed v0 is still a valid tx).
pub async fn resolve_instrument_lut<R: SolanaRpc + ?Sized>(
    rpc: &R,
    meta: &InstrMeta,
) -> anyhow::Result<ResolvedLut> {
    let addresses = match rpc
        .get_account_info(&meta.lut_address.to_string(), None)
        .await?
    {
        Some((_slot, bytes)) if bytes.len() > 56 => bytes[56..]
            .as_chunks::<32>()
            .0
            .iter()
            .map(|c| Pubkey::new_from_array(*c))
            .collect(),
        _ => Vec::new(),
    };
    Ok(ResolvedLut {
        address: meta.lut_address,
        addresses,
    })
}

/// Directory + the signer's client PDAs (the tx-build context).
#[derive(Clone, Debug)]
pub struct VenueContext {
    pub dir: VenueDirectory,
    pub signer: Pubkey,
    pub client_primary: Pubkey,
    pub client_community: Pubkey,
}

impl VenueContext {
    #[must_use]
    pub fn new(dir: VenueDirectory, signer: Pubkey) -> Self {
        let client_primary = client_account(
            &dir.program_id,
            dir.version,
            AccountType::ClientPrimary as u32,
            &signer,
        );
        let client_community = client_account(
            &dir.program_id,
            dir.version,
            AccountType::ClientCommunity as u32,
            &signer,
        );
        Self {
            dir,
            signer,
            client_primary,
            client_community,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::consts::{PROGRAM_ID, TOKEN_PROGRAM, USDC_MINT};

    fn goldens() -> serde_json::Value {
        serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/goldens.json"
        )))
        .expect("goldens.json parses")
    }

    fn pk(v: &serde_json::Value) -> Pubkey {
        Pubkey::from_str(v.as_str().expect("pubkey str")).expect("pubkey parses")
    }

    #[test]
    fn pda_derivations_match_kit_goldens() {
        let g = goldens();
        let program_id = Pubkey::from_str(PROGRAM_ID).unwrap();
        let version = g["version"].as_u64().unwrap() as u32;
        let signer = pk(&g["signer_pubkey"]);
        let auth = derive_drvs_authority(&program_id);
        assert_eq!(auth, pk(&g["pda"]["drvs_authority"]));
        assert_eq!(
            account_by_tag(&program_id, version, AccountType::Root as u32, &auth),
            pk(&g["pda"]["root_account"])
        );
        assert_eq!(
            account_by_tag(&program_id, version, AccountType::Community as u32, &auth),
            pk(&g["pda"]["community_account"])
        );
        assert_eq!(
            client_account(
                &program_id,
                version,
                AccountType::ClientPrimary as u32,
                &signer
            ),
            pk(&g["pda"]["client_primary"])
        );
        assert_eq!(
            client_account(
                &program_id,
                version,
                AccountType::ClientCommunity as u32,
                &signer
            ),
            pk(&g["pda"]["client_community"])
        );
        let usdc = Pubkey::from_str(USDC_MINT).unwrap();
        assert_eq!(
            program_token_account(&program_id, version, &usdc, &auth),
            pk(&g["pda"]["program_token_account_usdc"])
        );
        assert_eq!(
            associated_token_address(&signer, &Pubkey::from_str(TOKEN_PROGRAM).unwrap(), &usdc),
            pk(&g["pda"]["ata_usdc"])
        );
        let lut_slot = g["pda"]["lut_slot"].as_u64().unwrap();
        assert_eq!(
            lookup_table_address(&signer, lut_slot),
            pk(&g["pda"]["lut_address_for_slot"])
        );
    }

    #[test]
    fn seed_transposition_is_load_bearing() {
        // Swapping seed order must change the PDA — guards against a
        // "helpful" refactor unifying the two byte orders.
        let program_id = Pubkey::from_str(PROGRAM_ID).unwrap();
        let auth = derive_drvs_authority(&program_id);
        let correct = account_by_tag(&program_id, 1, 2, &auth);
        let mut transposed = [0u8; 8];
        transposed[..4].copy_from_slice(&2u32.to_le_bytes()); // tag first = WRONG for PDAs
        transposed[4..].copy_from_slice(&1u32.to_le_bytes());
        let wrong = Pubkey::find_program_address(&[&transposed, auth.as_ref()], &program_id).0;
        assert_ne!(correct, wrong);
    }

    fn directory(version: u32) -> VenueDirectory {
        VenueDirectory {
            program_id: Pubkey::default(),
            version,
            drvs_authority: Pubkey::default(),
            root_account: Pubkey::default(),
            community_account: Pubkey::default(),
            tokens: BTreeMap::new(),
            instruments: BTreeMap::new(),
        }
    }

    /// The reads are one map a process: each test names a source of its own.
    fn source(test: &str) -> DirectorySource {
        DirectorySource {
            rpc_url: format!("https://{test}.example"),
            api_key_path: None,
            commitment: Commitment::Confirmed,
            program_id: Pubkey::default(),
            version: 1,
        }
    }

    /// The version of the directory `shared_directory` gives when its own
    /// read would take a second and give `mine`.
    async fn shared(source: &DirectorySource, mine: u32) -> u32 {
        let read = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(directory(mine))
        };
        let dir = shared_directory(source.clone(), read).await;
        dir.expect("directory").version
    }

    #[tokio::test(start_paused = true)]
    async fn a_directory_read_serves_the_connects_of_its_source_for_a_minute() {
        let source = source("minute");
        assert_eq!(shared(&source, 1).await, 1);
        tokio::time::advance(DIRECTORY_SHARE - Duration::from_millis(1_001)).await;
        assert_eq!(shared(&source, 2).await, 1, "59.999 s after its start");
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(shared(&source, 3).await, 3, "60 s after its start");
    }

    #[tokio::test(start_paused = true)]
    async fn a_connect_during_a_read_waits_for_it() {
        let source = source("during");
        let started = Instant::now();
        let both = tokio::join!(shared(&source, 1), shared(&source, 2));
        assert_eq!(both, (1, 1));
        assert_eq!(started.elapsed(), Duration::from_secs(1), "one read");
    }

    #[tokio::test(start_paused = true)]
    async fn a_directory_read_serves_no_other_source() {
        let first = source("other");
        assert_eq!(shared(&first, 1).await, 1);
        let others = [
            DirectorySource {
                rpc_url: "https://another.example".to_owned(),
                ..first.clone()
            },
            DirectorySource {
                api_key_path: Some(PathBuf::from("/key")),
                ..first.clone()
            },
            DirectorySource {
                commitment: Commitment::Finalized,
                ..first.clone()
            },
            DirectorySource {
                program_id: Pubkey::new_from_array([1; 32]),
                ..first.clone()
            },
            DirectorySource {
                version: 2,
                ..first.clone()
            },
        ];
        for other in others {
            assert_eq!(shared(&other, 2).await, 2, "{other:?}");
        }
        assert_eq!(shared(&first, 3).await, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_directory_read_that_fails_serves_no_one() {
        let source = source("fails");
        let failed = shared_directory(source.clone(), async { anyhow::bail!("refused") }).await;
        assert_eq!(failed.expect_err("its own").to_string(), "refused");
        assert_eq!(shared(&source, 2).await, 2);
    }

    #[test]
    fn memcmp_is_tag_then_version() {
        let b58 = discriminator_memcmp_base58(7, 1);
        let bytes = bs58::decode(&b58).into_vec().unwrap();
        assert_eq!(&bytes[..4], &7u32.to_le_bytes());
        assert_eq!(&bytes[4..], &1u32.to_le_bytes());
    }
}
