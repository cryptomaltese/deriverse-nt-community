//! RPC provider credential (spec §2.6): an API key read from a file and sent
//! as the [`API_KEY_HEADER`] header of every HTTP request and websocket
//! handshake of a transport built with it. The key's value never appears in
//! a URL, an error, `Debug` output or a log record this crate writes
//! (Invariant 10), unless the endpoint sends it back: an error and a reject
//! reason quote the endpoint's own text (an error body's first 200
//! characters; a JSON-RPC error's message and logs whole). The file's path
//! may appear. Outside the crate: at `trace`,
//! `tungstenite::handshake::client` logs the handshake request with its
//! headers. An HTTP client sends the header to the origin of the URL it was
//! built with only (`rpc_url`'s, or `send_rpc_url`'s or `fallback_rpc_url`'s
//! with that endpoint's own key): a redirect to another origin ends the
//! request.

use std::fmt;
use std::path::Path;

/// The header that carries the key.
pub const API_KEY_HEADER: &str = "x-api-key";

/// An RPC provider API key. Only [`ApiKey::load`] builds one, and only the
/// two transports read its value.
#[derive(Clone)]
pub struct ApiKey(String);

impl ApiKey {
    /// Read the key from `path`: the file's content without surrounding
    /// whitespace. On any failure the error names the PATH, never the
    /// content.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let display = path.display();
        let raw = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("cannot read API key file {display}: {e}"))?;
        Self::from_content(&raw).ok_or_else(|| {
            anyhow::anyhow!(
                "API key file {display} must hold one key of visible ASCII characters, and not \
                 a keypair (a JSON byte array)"
            )
        })
    }

    /// `None` unless the trimmed content is one run of visible ASCII (what
    /// an HTTP header value can carry) that is not a JSON byte array: the
    /// wallet keypair file (`tx::keys`) is one such run too.
    pub(crate) fn from_content(raw: &str) -> Option<Self> {
        let key = raw.trim();
        let visible = !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic());
        let keypair = serde_json::from_str::<Vec<u8>>(key).is_ok();
        (visible && !keypair).then(|| Self(key.to_string()))
    }

    /// The key's value, for the header and nothing else.
    pub(crate) fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(<redacted>)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file under the OS temp dir, named by this process's id and the
    /// calling test's `name`.
    fn key_file(name: &str, content: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("{}-apikey-{name}", std::process::id()));
        std::fs::write(&path, content).expect("write fixture");
        path
    }

    #[test]
    fn load_reads_the_key_without_surrounding_whitespace() {
        let path = key_file("trim", "  k-3f9a-SECRET\n");
        assert_eq!(ApiKey::load(&path).expect("key").expose(), "k-3f9a-SECRET");
    }

    #[test]
    fn load_errors_name_the_path_never_the_content() {
        for (name, content) in [
            ("empty", "\n"),
            ("two-words", "k-3f9a SECRET"),
            ("control", "k-3f9a\u{7}SECRET"),
            ("non-ascii", "k-3f9a-SECRÉT"),
        ] {
            let path = key_file(name, content);
            let err = ApiKey::load(&path).expect_err(name).to_string();
            assert!(err.contains(&path.display().to_string()), "{name}: {err}");
            assert!(!err.contains("3f9a"), "{name}: {err}");
        }
        let missing = std::env::temp_dir().join(format!("{}-apikey-missing", std::process::id()));
        let err = ApiKey::load(&missing).expect_err("missing").to_string();
        assert!(err.contains(&missing.display().to_string()), "{err}");
    }

    /// `drv-setup keygen` writes the wallet keypair as one line of visible
    /// ASCII: a path swapped for the key file's would send it as a header.
    #[test]
    fn a_keypair_file_is_not_an_api_key() {
        let keypair: Vec<u8> = (0..64).collect();
        let content = serde_json::to_string(&keypair).expect("json");
        let path = key_file("keypair", &content);
        let err = ApiKey::load(&path)
            .map(|_| ())
            .expect_err("a keypair file")
            .to_string();
        assert!(err.contains(&path.display().to_string()), "{err}");
        assert!(!err.contains("12,13"), "{err}");
    }

    #[test]
    fn debug_never_shows_the_key() {
        let key = ApiKey::from_content("k-3f9a-SECRET").expect("key");
        let shown = format!("{key:?} {:?}", Some(key.clone()));
        assert!(!shown.contains("3f9a"), "{shown}");
    }
}
