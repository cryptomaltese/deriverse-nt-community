//! Hot-wallet keypair loading (spec §2.6, Invariant 10): the key bytes
//! never serialize into any log, error, or debug output — only the pubkey
//! and the keypair PATH are ever printed. File format: Solana-CLI-style,
//! a JSON array of 64 bytes (32-byte seed ++ 32-byte pubkey).

use std::path::Path;

use ed25519_dalek::SigningKey;
use solana_pubkey::Pubkey;

/// Load a Solana-CLI-format keypair file. On any failure the error names
/// the PATH, never the file's bytes (Invariant 10).
pub fn load_signing_key(path: &Path) -> anyhow::Result<SigningKey> {
    let display = path.display();
    let raw = std::fs::read_to_string(path)
        .map_err(|e| anyhow::anyhow!("cannot read keypair file {display}: {e}"))?;
    let bytes: Vec<u8> = serde_json::from_str(&raw)
        .map_err(|_| anyhow::anyhow!("keypair file {display} is not a JSON byte array"))?;
    anyhow::ensure!(
        bytes.len() == 64,
        "keypair file {display} must hold 64 bytes"
    );
    let seed: [u8; 32] = bytes[..32].try_into().expect("seed slice");
    let key = SigningKey::from_bytes(&seed);
    anyhow::ensure!(
        key.verifying_key().to_bytes()[..] == bytes[32..],
        "keypair file {display} pubkey half does not match its seed"
    );
    Ok(key)
}

/// The signer's Solana pubkey.
#[must_use]
pub fn signer_pubkey(key: &SigningKey) -> Pubkey {
    Pubkey::new_from_array(key.verifying_key().to_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Writes a keypair file under the OS temp dir, named by this process's
    /// id and the calling test's `name`: unique per process and per test.
    fn write_keypair_file(name: &str, seed: [u8; 32], pubkey_half: [u8; 32]) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("{}-{name}", std::process::id()));
        let mut bytes = Vec::with_capacity(64);
        bytes.extend_from_slice(&seed);
        bytes.extend_from_slice(&pubkey_half);
        std::fs::write(&path, serde_json::to_string(&bytes).expect("json")).expect("write fixture");
        path
    }

    #[test]
    fn loads_solana_cli_keypair_file() {
        let seed = [7u8; 32];
        let key = SigningKey::from_bytes(&seed);
        let path = write_keypair_file(
            "drv-keys-test-good.json",
            seed,
            key.verifying_key().to_bytes(),
        );
        let loaded = load_signing_key(&path).expect("loads");
        assert_eq!(signer_pubkey(&loaded), signer_pubkey(&key));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn bad_file_errors_name_the_path_never_the_bytes() {
        // Distinctive, easy-to-spot seed: its Debug rendering is the canary
        // an error message must never contain.
        let seed: [u8; 32] = core::array::from_fn(|i| i as u8 + 1);
        let path = write_keypair_file(
            "drv-keys-test-bad.json",
            seed,
            [0u8; 32], // mismatched pubkey half
        );
        let err = load_signing_key(&path).unwrap_err().to_string();
        assert!(
            err.contains(&path.display().to_string()),
            "error must name the path: {err}"
        );
        assert!(
            !err.contains(&format!("{seed:?}")),
            "error must never leak the seed bytes: {err}"
        );
        let _ = std::fs::remove_file(&path);
    }
}
