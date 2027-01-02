//! The steer file: a JSON document of a ladder's numbers, a `seq` and,
//! optionally, `requote_steps`, `min_action_gap_ms`, `requote_taken`, a price
//! `range` and the total amounts of `stop_after`, read by a thread of its own
//! every poll. The
//! last valid document is published behind a lock; the strategy reads it at a
//! decision with no file access. README, "Ladder mode".

use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::cli::{ASSET_DECS, CRNCY_DECS};
use crate::config::{self, Config, Numbers, RawSide};
use crate::ladder::{Side, MAX_QUOTES};
use crate::ladder_mode::WHOLE_ORDER;
use crate::price::from_raw;
use crate::range::Range;
use crate::stop_after::StopAfter;

/// The most bytes a steer file holds.
pub const MAX_STEER_BYTES: u64 = 65_536;

/// A steer document: `version` counts the published ones from 1 (0: not
/// published), the rest is the document's (`None`: a field it does not have;
/// a `range` it does not have is one of no limit). `requote_taken` is in
/// 1/[`WHOLE_ORDER`] of an order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Published {
    pub version: u64,
    pub seq: u64,
    pub numbers: Numbers,
    pub requote_steps: Option<u32>,
    pub min_action_gap_ms: Option<u64>,
    pub requote_taken: Option<u32>,
    pub range: Range,
    pub stop_after: Option<StopAfter>,
}

impl Published {
    /// The `requote_steps` and `min_action_gap_ms` in force under this
    /// version: each the document's when it has it, else `cfg`'s.
    #[must_use]
    pub fn settings(&self, cfg: &Config) -> (u32, u64) {
        (
            self.requote_steps.unwrap_or(cfg.requote_steps),
            self.min_action_gap_ms.unwrap_or(cfg.min_action_gap_ms),
        )
    }
}

/// What one poll changed: numbers published, or a content refused (its
/// reason quotes nothing of the file).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Note {
    Accepted(Published),
    Refused(String),
}

/// One read of the steer file: no file, a read that failed (its reason),
/// or its bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Read {
    Missing,
    Failed(String),
    Bytes(Vec<u8>),
}

/// The steer document: `seq`, the two sides as the `[ladder]` table writes
/// them, two of the config's keys, the orders taken that place a ladder again,
/// a price range and the total amounts, the five optional. An unknown field is
/// refused.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Doc {
    seq: u64,
    bid: RawSide,
    ask: RawSide,
    requote_steps: Option<u32>,
    min_action_gap_ms: Option<u64>,
    requote_taken: Option<f64>,
    range: Option<RawRange>,
    stop_after: Option<RawStopAfter>,
}

/// The document's `range`: two prices in USD, each optional.
#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRange {
    min: Option<f64>,
    max: Option<f64>,
}

/// The document's `stop_after`: the count's id, and an amount in USDC and one
/// in SOL, each optional.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawStopAfter {
    id: u64,
    usdc: Option<f64>,
    sol: Option<f64>,
}

/// A steer document, version 0: its numbers, `requote_steps` and
/// `min_action_gap_ms` validated as the config's are (`config::numbers`,
/// `config::check_requote`), its `requote_taken` by [`orders_taken`], its range
/// by [`Range::new`], its amounts by [`StopAfter::new`]. A document that is no JSON of it is refused by its
/// position and serde's category, never its text.
pub fn parse_steer(bytes: &[u8]) -> Result<Published, String> {
    let doc: Doc = serde_json::from_slice(bytes).map_err(|e| {
        format!(
            "JSON at line {}, column {}: {:?}",
            e.line(),
            e.column(),
            e.classify()
        )
    })?;
    let numbers = config::numbers(&doc.bid, &doc.ask).map_err(|e| format!("{e:#}"))?;
    config::check_requote(doc.requote_steps, doc.min_action_gap_ms)
        .map_err(|e| format!("{e:#}"))?;
    let RawRange { min, max } = doc.range.unwrap_or_default();
    Ok(Published {
        version: 0,
        seq: doc.seq,
        numbers,
        requote_steps: doc.requote_steps,
        min_action_gap_ms: doc.min_action_gap_ms,
        requote_taken: doc.requote_taken.map(orders_taken).transpose()?,
        range: Range::new(min, max)?,
        stop_after: doc
            .stop_after
            .map(|s| StopAfter::new(s.id, s.usdc, s.sol))
            .transpose()?,
    })
}

/// `orders`, a number of orders, in 1/[`WHOLE_ORDER`] to the nearest, at most
/// [`MAX_QUOTES`] orders (a ladder has no more: all of them). Refused, its value
/// not quoted: not finite, or < 0.
fn orders_taken(orders: f64) -> Result<u32, String> {
    if !orders.is_finite() || orders < 0.0 {
        return Err("requote_taken must be a finite number of at least 0".to_owned());
    }
    // Within `u32` once held to the most.
    Ok((orders.min(MAX_QUOTES as f64) * f64::from(WHOLE_ORDER)).round() as u32)
}

/// The steer file at `path`: `Missing` when there is none, `Failed` with
/// the error's kind, or with "larger than [`MAX_STEER_BYTES`] bytes".
pub fn read_steer(path: &Path) -> Read {
    let file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Read::Missing,
        Err(e) => return Read::Failed(e.kind().to_string()),
    };
    let mut bytes = Vec::new();
    if let Err(e) = file.take(MAX_STEER_BYTES + 1).read_to_end(&mut bytes) {
        return Read::Failed(e.kind().to_string());
    }
    if bytes.len() as u64 > MAX_STEER_BYTES {
        return Read::Failed(format!("larger than {MAX_STEER_BYTES} bytes"));
    }
    Read::Bytes(bytes)
}

/// The reader's state between polls: the last read and the numbers
/// published.
#[derive(Debug, Default)]
pub struct Watch {
    last: Option<Read>,
    published: Option<Published>,
}

impl Watch {
    /// The note of one poll's `read`: none when it equals the previous
    /// poll's, when there is no file (the published numbers stay), or when
    /// it parses to the published document; `Refused` for a failed read or a
    /// content [`parse_steer`] refuses; else the next version, `Accepted`.
    pub fn step(&mut self, read: Read) -> Option<Note> {
        if self.last.as_ref() == Some(&read) {
            return None;
        }
        let note = match &read {
            Read::Missing => None,
            Read::Failed(reason) => Some(Note::Refused(reason.clone())),
            Read::Bytes(bytes) => match parse_steer(bytes) {
                Err(reason) => Some(Note::Refused(reason)),
                Ok(doc) => {
                    let version = self.published.map_or(0, |p| p.version);
                    if self.published == Some(Published { version, ..doc }) {
                        None
                    } else {
                        let p = Published {
                            version: version + 1,
                            ..doc
                        };
                        self.published = Some(p);
                        Some(Note::Accepted(p))
                    }
                }
            },
        };
        self.last = Some(read);
        note
    }

    #[must_use]
    pub fn published(&self) -> Option<Published> {
        self.published
    }
}

/// What the reader thread hands the strategy.
#[derive(Debug, Default)]
struct Shared {
    latest: Option<Published>,
    notes: Vec<Note>,
}

/// The reader thread of one steer file: it reads the file at once and then
/// every poll, and publishes each note and the numbers in force. Dropping
/// it stops the thread at its next poll.
pub struct SteerReader {
    shared: Arc<Mutex<Shared>>,
    stop: Arc<AtomicBool>,
}

impl SteerReader {
    /// Starts the thread reading `path` every `poll`.
    pub fn start(path: PathBuf, poll: Duration) -> std::io::Result<Self> {
        let shared = Arc::new(Mutex::new(Shared::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let (to, stopped) = (shared.clone(), stop.clone());
        std::thread::Builder::new()
            .name("drv-quoter-steer".to_owned())
            .spawn(move || {
                let mut watch = Watch::default();
                while !stopped.load(Ordering::Acquire) {
                    if let Some(note) = watch.step(read_steer(&path)) {
                        let mut s = lock(&to);
                        if let Note::Accepted(p) = note {
                            s.latest = Some(p);
                        }
                        s.notes.push(note);
                    }
                    std::thread::sleep(poll);
                }
            })?;
        Ok(Self { shared, stop })
    }

    /// The numbers in force, none before a first valid content.
    #[must_use]
    pub fn latest(&self) -> Option<Published> {
        lock(&self.shared).latest
    }

    /// The notes since the last call, oldest first.
    #[must_use]
    pub fn drain(&self) -> Vec<Note> {
        std::mem::take(&mut lock(&self.shared).notes)
    }
}

impl Drop for SteerReader {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

/// The shared state; a poisoned lock is taken as it is (each write leaves
/// it whole).
fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The `steer` event of `p`: its `seq`, its numbers, budgets in display
/// units (the bid's USDC, the ask's SOL) and limits in USD (null: none), its
/// [`Published::settings`] over
/// `cfg`, its `requote_taken` in orders (null: none), its range in USD (null:
/// no limit), and its total amounts in USDC and SOL (null: none).
#[must_use]
pub fn steer_line(ts: u64, p: &Published, cfg: &Config) -> Value {
    let (requote_steps, min_action_gap_ms) = p.settings(cfg);
    let side = |s: &Side, decs: u32, limit: Option<i64>| {
        json!({
            "near": s.near, "far": s.far, "tilt": s.tilt, "count": s.count,
            "budget": s.budget as f64 / 10_f64.powi(decs as i32),
            "limit": limit.map(from_raw),
        })
    };
    let [bid_limit, ask_limit] = p.numbers.limits;
    json!({
        "ts": ts, "kind": "steer", "seq": p.seq,
        "bid": side(&p.numbers.bid, CRNCY_DECS, bid_limit),
        "ask": side(&p.numbers.ask, ASSET_DECS, ask_limit),
        "requote_steps": requote_steps, "min_action_gap_ms": min_action_gap_ms,
        "requote_taken": p.requote_taken.map(|t| f64::from(t) / f64::from(WHOLE_ORDER)),
        "range": range_usd(&p.range),
        "stop_after": p.stop_after.map(|s| s.json()),
    })
}

/// `range` in USD, a null for an edge it does not have.
#[must_use]
pub fn range_usd(range: &Range) -> Value {
    json!({"min": range.min.map(from_raw), "max": range.max.map(from_raw)})
}

/// The `steer_refused` event of `reason`.
#[must_use]
pub fn refused_line(ts: u64, reason: &str) -> Value {
    json!({"ts": ts, "kind": "steer_refused", "reason": reason})
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;

    const DOC: &str = r#"{"seq":7,"bid":{"near":1,"far":8,"tilt":10000,"count":4,"budget":2.5},"ask":{"near":1,"far":8,"tilt":10000,"count":4,"budget":0.08}}"#;

    /// `DOC`'s numbers, raw.
    fn doc_numbers() -> Numbers {
        let side = |budget: i64| Side {
            near: 1,
            far: 8,
            tilt: 10_000,
            budget,
            count: 4,
        };
        Numbers {
            bid: side(2_500_000),
            ask: side(80_000_000),
            limits: [None; 2],
        }
    }

    /// `DOC` as the first version.
    fn first_doc() -> Published {
        Published {
            version: 1,
            seq: 7,
            numbers: doc_numbers(),
            requote_steps: None,
            min_action_gap_ms: None,
            requote_taken: None,
            range: Range::default(),
            stop_after: None,
        }
    }

    /// `DOC` with each `(from, to)` of `edits` applied, each found in it.
    fn edited(edits: &[(&str, &str)]) -> Vec<u8> {
        let mut text = DOC.to_owned();
        for (from, to) in edits {
            assert!(text.contains(from), "{from}");
            text = text.replace(from, to);
        }
        text.into_bytes()
    }

    /// `DOC` with `fields` after its `seq`.
    fn with(fields: &str) -> Vec<u8> {
        edited(&[("\"seq\":7", &format!("\"seq\":7,{fields}"))])
    }

    fn bytes(text: &str) -> Read {
        Read::Bytes(text.as_bytes().to_vec())
    }

    /// A watch that has published `DOC`.
    fn watching_doc() -> Watch {
        let mut w = Watch::default();
        assert!(matches!(w.step(bytes(DOC)), Some(Note::Accepted(_))));
        w
    }

    #[test]
    fn a_steer_document_parses_to_its_seq_and_numbers() {
        assert_eq!(
            parse_steer(DOC.as_bytes()),
            Ok(Published {
                version: 0,
                ..first_doc()
            })
        );
    }

    #[test]
    fn a_steer_document_s_limits_are_its_sides_own_and_a_new_one_is_a_new_version() {
        let limited = |bid: &str, ask: &str| {
            let doc = edited(&[
                ("\"budget\":2.5", &format!("\"budget\":2.5{bid}")),
                ("\"budget\":0.08", &format!("\"budget\":0.08{ask}")),
            ]);
            String::from_utf8(doc).expect("text")
        };
        let limits = |text: &str| parse_steer(text.as_bytes()).map(|p| p.numbers.limits);
        let ask = limited("", ",\"limit\":56.0");
        assert_eq!(limits(&ask), Ok([None, Some(56_000_000_000)]));
        let bid = limited(",\"limit\":54.25", ",\"limit\":null");
        assert_eq!(limits(&bid), Ok([Some(54_250_000_000), None]));
        let refused = limits(&limited("", ",\"limit\":-61.25")).expect_err("refused");
        assert_eq!(refused, "ladder.ask.limit is not a price above 0");
        let mut w = watching_doc();
        let Some(Note::Accepted(p)) = w.step(bytes(&ask)) else {
            panic!("a new limit is a new version");
        };
        assert_eq!((p.version, p.numbers.limits[1]), (2, Some(56_000_000_000)));
        let cfg = config::parse(include_str!("../config/ladder.toml")).expect("the ladder example");
        let line = steer_line(5, &p, &cfg);
        assert_eq!(
            (&line["bid"]["limit"], &line["ask"]["limit"]),
            (&Value::Null, &json!(56.0))
        );
    }

    #[test]
    fn a_steer_document_may_have_requote_steps_and_min_action_gap_ms() {
        let parsed = |fields: &str| parse_steer(&with(fields));
        for (fields, requote_steps, min_action_gap_ms) in [
            ("\"requote_steps\":3", Some(3), None),
            ("\"min_action_gap_ms\":0", None, Some(0)),
            ("\"min_action_gap_ms\":86400000", None, Some(86_400_000)),
            (
                "\"requote_steps\":1,\"min_action_gap_ms\":500",
                Some(1),
                Some(500),
            ),
            // A null is a field absent.
            (
                "\"requote_steps\":null,\"min_action_gap_ms\":null",
                None,
                None,
            ),
        ] {
            let doc = Published {
                version: 0,
                requote_steps,
                min_action_gap_ms,
                ..first_doc()
            };
            assert_eq!(parsed(fields), Ok(doc), "{fields}");
        }
        // Out of the config's bounds: refused by the key, never the value.
        for (fields, key, value) in [
            ("\"requote_steps\":0", "requote_steps", None),
            (
                "\"min_action_gap_ms\":86400001",
                "min_action_gap_ms",
                Some("86400001"),
            ),
        ] {
            let e = parsed(fields).expect_err(fields);
            assert!(e.starts_with(key), "{e}");
            assert!(value.is_none_or(|v| !e.contains(v)), "{e}");
        }
        // No whole number of its width, or a field that is neither.
        for fields in [
            "\"requote_steps\":\"3\"",
            "\"requote_steps\":2.5",
            "\"requote_steps\":-1",
            "\"requote_steps\":4294967296",
            "\"min_action_gap_ms\":true",
            "\"min_action_gap_ms\":\"500\"",
            "\"requote_steps\":3,\"requote_step\":3",
        ] {
            let e = parsed(fields).expect_err(fields);
            assert!(e.starts_with("JSON at line 1, column "), "{e}");
        }
    }

    #[test]
    fn a_steer_document_may_have_requote_taken() {
        let parsed = |fields: &str| parse_steer(&with(fields)).map(|p| p.requote_taken);
        for (fields, taken) in [
            ("\"requote_taken\":1", Some(10_000)),
            ("\"requote_taken\":0", Some(0)),
            ("\"requote_taken\":0.5", Some(5_000)),
            ("\"requote_taken\":2.0", Some(20_000)),
            // As many as a ladder has at most.
            ("\"requote_taken\":32", Some(320_000)),
            ("\"requote_taken\":1e300", Some(320_000)),
            ("\"requote_taken\":null", None),
            ("\"requote_steps\":3", None),
        ] {
            assert_eq!(parsed(fields), Ok(taken), "{fields}");
        }
        let e = parsed("\"requote_taken\":-77.5").expect_err("negative");
        assert!(
            e.starts_with("requote_taken ") && !e.contains("77.5"),
            "{e}"
        );
        assert!(orders_taken(f64::NAN).is_err() && orders_taken(f64::INFINITY).is_err());
        let e = parsed("\"requote_taken\":\"1\"").expect_err("no number");
        assert!(e.starts_with("JSON at line 1, column "), "{e}");
        // A changed one is the next version.
        let mut w = watching_doc();
        let mut step = |fields: &str| match w.step(Read::Bytes(with(fields))) {
            Some(Note::Accepted(p)) => Some((p.version, p.requote_taken)),
            None => None,
            refused => panic!("{refused:?}"),
        };
        assert_eq!(step("\"requote_taken\":1"), Some((2, Some(10_000))));
        assert_eq!(step("\"requote_taken\":1.0"), None);
        assert_eq!(step("\"requote_taken\":null"), Some((3, None)));
    }

    #[test]
    fn a_steer_document_may_have_total_amounts() {
        let parsed = |fields: &str| parse_steer(&with(fields)).map(|p| p.stop_after);
        let amounts = |usdc: Option<i64>, sol: Option<i64>| {
            Some(StopAfter {
                id: 3,
                usdc: usdc.map(|v| v * 1_000_000),
                sol: sol.map(|v| v * 1_000_000_000),
            })
        };
        for (fields, doc) in [
            (
                "\"stop_after\":{\"id\":3,\"usdc\":600.0,\"sol\":null}",
                amounts(Some(600), None),
            ),
            (
                "\"stop_after\":{\"id\":3,\"sol\":5}",
                amounts(None, Some(5)),
            ),
            ("\"stop_after\":{\"id\":3}", amounts(None, None)),
            ("\"stop_after\":null", None),
        ] {
            assert_eq!(parsed(fields), Ok(doc), "{fields}");
        }
        for (fields, starts) in [
            (
                "\"stop_after\":{\"id\":3,\"usdc\":-77.5}",
                "stop_after.usdc ",
            ),
            ("\"stop_after\":{\"id\":3,\"sol\":0}", "stop_after.sol "),
            // No id, no whole number, a field that is none.
            ("\"stop_after\":{\"usdc\":77.5}", "JSON at line 1"),
            ("\"stop_after\":{\"id\":-1,\"usdc\":77.5}", "JSON at line 1"),
            ("\"stop_after\":{\"id\":3,\"usd\":77.5}", "JSON at line 1"),
        ] {
            let e = parsed(fields).expect_err(fields);
            assert!(e.starts_with(starts) && !e.contains("77.5"), "{e}");
        }
    }

    #[test]
    fn a_steer_document_may_have_a_price_range() {
        let parsed = |fields: &str| parse_steer(&with(fields)).map(|p| p.range);
        let usd = |p: i64| p * 1_000_000_000;
        for (fields, min, max) in [
            ("\"range\":{\"min\":56.0,\"max\":64}", Some(56), Some(64)),
            ("\"range\":{\"min\":56}", Some(56), None),
            ("\"range\":{\"min\":null,\"max\":64}", None, Some(64)),
            ("\"range\":{}", None, None),
            ("\"range\":null", None, None),
        ] {
            let range = Range {
                min: min.map(usd),
                max: max.map(usd),
            };
            assert_eq!(parsed(fields), Ok(range), "{fields}");
        }
        // Refused by the key, never the value.
        for (fields, key) in [
            ("\"range\":{\"min\":0}", "range.min"),
            ("\"range\":{\"max\":-64.5}", "range.max"),
            ("\"range\":{\"min\":64.5,\"max\":56}", "range.min"),
        ] {
            let e = parsed(fields).expect_err(fields);
            assert!(e.starts_with(key) && !e.contains("64.5"), "{e}");
        }
        for fields in [
            "\"range\":64",
            "\"range\":{\"min\":\"56\"}",
            "\"range\":{\"mim\":56}",
        ] {
            let e = parsed(fields).expect_err(fields);
            assert!(e.starts_with("JSON at line 1, column "), "{e}");
        }
    }

    #[test]
    fn a_changed_range_publishes_the_next_version() {
        let mut w = watching_doc();
        let mut step = |fields: &str| match w.step(Read::Bytes(with(fields))) {
            Some(Note::Accepted(p)) => Some((p.version, p.range.min, p.range.max)),
            None => None,
            refused => panic!("{refused:?}"),
        };
        let (a, b) = (56_000_000_000, 64_000_000_000);
        assert_eq!(step("\"range\":{}"), None);
        assert_eq!(step("\"range\":{\"min\":56}"), Some((2, Some(a), None)));
        assert_eq!(step("\"range\":{\"min\":56.0}"), None);
        assert_eq!(
            step("\"range\":{\"min\":56,\"max\":64}"),
            Some((3, Some(a), Some(b)))
        );
        assert_eq!(step("\"range\":null"), Some((4, None, None)));
    }

    #[test]
    fn a_steer_document_is_validated_as_the_config_is() {
        for bad in [
            edited(&[("\"seq\":7,", "")]),
            edited(&[("\"seq\":7", "\"seq\":-1")]),
            edited(&[("\"seq\":7", "\"seq\":7,\"width\":3")]),
            edited(&[("\"budget\":2.5", "\"budget\":2.5,\"width\":3")]),
            edited(&[
                ("\"count\":4,\"budget\":2.5", "\"count\":17,\"budget\":2.5"),
                (
                    "\"count\":4,\"budget\":0.08",
                    "\"count\":16,\"budget\":0.08",
                ),
            ]),
            edited(&[(
                "\"tilt\":10000,\"count\":4,\"budget\":2.5",
                "\"tilt\":20001,\"count\":4,\"budget\":2.5",
            )]),
            edited(&[("\"budget\":2.5", "\"budget\":-1")]),
        ] {
            let text = String::from_utf8(bad.clone()).expect("utf-8");
            assert!(parse_steer(&bad).is_err(), "{text}");
        }
        // A refusal quotes nothing of the file.
        let secret = edited(&[("\"seq\":7", "\"seq\":\"SECRET-77\"")]);
        let e = parse_steer(&secret).expect_err("a string seq");
        assert!(!e.contains("SECRET-77"), "{e}");
        assert!(e.starts_with("JSON at line 1, column "), "{e}");
    }

    #[test]
    fn a_new_valid_content_publishes_one_version() {
        let mut w = Watch::default();
        assert_eq!(w.published(), None);
        let first = first_doc();
        assert_eq!(w.step(bytes(DOC)), Some(Note::Accepted(first)));
        assert_eq!(w.step(bytes(DOC)), None);
        // Another content of the same seq and numbers.
        let spaced = edited(&[(",", ", "), (":", ": ")]);
        assert_eq!(w.step(Read::Bytes(spaced)), None);
        assert_eq!(w.published(), Some(first));
        // A new seq of the same numbers.
        let second = Published {
            version: 2,
            seq: 8,
            ..first
        };
        let eight = edited(&[("\"seq\":7", "\"seq\":8")]);
        assert_eq!(w.step(Read::Bytes(eight)), Some(Note::Accepted(second)));
        assert_eq!(w.published(), Some(second));
    }

    #[test]
    fn a_changed_requote_steps_or_min_action_gap_ms_publishes_the_next_version() {
        let mut w = watching_doc();
        let first = w.published().expect("published");
        let mut last = first;
        for (fields, requote_steps, min_action_gap_ms) in [
            ("\"requote_steps\":3", Some(3), None),
            ("\"requote_steps\":4", Some(4), None),
            (
                "\"requote_steps\":4,\"min_action_gap_ms\":500",
                Some(4),
                Some(500),
            ),
            ("\"min_action_gap_ms\":500", None, Some(500)),
        ] {
            let next = Published {
                version: last.version + 1,
                requote_steps,
                min_action_gap_ms,
                ..first
            };
            let doc = with(fields);
            assert_eq!(
                w.step(Read::Bytes(doc.clone())),
                Some(Note::Accepted(next)),
                "{fields}"
            );
            // The same content, then another content of the same fields.
            assert_eq!(w.step(Read::Bytes(doc.clone())), None, "{fields}");
            let spaced = [doc.as_slice(), b"\n"].concat();
            assert_eq!(w.step(Read::Bytes(spaced)), None, "{fields}");
            last = next;
        }
        // Both fields removed.
        let none = Published {
            version: last.version + 1,
            ..first
        };
        assert_eq!(w.step(bytes(DOC)), Some(Note::Accepted(none)));
        // A value refused changes nothing.
        let refused = w.step(Read::Bytes(with("\"requote_steps\":0")));
        assert!(matches!(refused, Some(Note::Refused(_))), "{refused:?}");
        assert_eq!(w.published(), Some(none));
    }

    #[test]
    fn an_invalid_content_is_refused_once_and_changes_nothing() {
        let mut w = watching_doc();
        let half = "{\"seq\": 8, \"bid\": ";
        assert!(matches!(w.step(bytes(half)), Some(Note::Refused(_))));
        assert_eq!(w.step(bytes(half)), None);
        let p = w.published().expect("published");
        assert_eq!((p.version, p.seq), (1, 7));
    }

    #[test]
    fn a_missing_or_removed_file_keeps_the_numbers_in_force() {
        let mut w = watching_doc();
        let before = w.published();
        assert_eq!(w.step(Read::Missing), None);
        assert_eq!(w.published(), before);
        assert_eq!(w.step(bytes(DOC)), None);
        let denied = Read::Failed("permission denied".to_owned());
        assert_eq!(
            w.step(denied.clone()),
            Some(Note::Refused("permission denied".to_owned()))
        );
        assert_eq!(w.step(denied), None);
        assert_eq!(w.published(), before);
    }

    #[test]
    fn an_oversized_file_is_refused() {
        let path = std::env::temp_dir().join(format!(
            "drv-quoter-steer-size-test-{}.json",
            std::process::id()
        ));
        let size = usize::try_from(MAX_STEER_BYTES).expect("a usize");
        std::fs::write(&path, vec![b' '; size + 1]).expect("the test file");
        let over = read_steer(&path);
        std::fs::write(&path, vec![b' '; size]).expect("the test file");
        let at = read_steer(&path);
        let _ = std::fs::remove_file(&path);
        assert_eq!(over, Read::Failed("larger than 65536 bytes".to_owned()));
        assert_eq!(at, Read::Bytes(vec![b' '; size]));
        assert_eq!(read_steer(&path), Read::Missing);
    }

    /// `bytes` written to `path` by a temp file renamed onto it.
    fn put(path: &Path, bytes: &[u8]) {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, bytes).expect("the temp file");
        std::fs::rename(&tmp, path).expect("the rename");
    }

    /// Waits until `done`, 5 s of real time at most.
    fn wait_for(what: &str, mut done: impl FnMut() -> bool) {
        let until = Instant::now() + Duration::from_secs(5);
        while !done() {
            assert!(Instant::now() < until, "{what}: not within 5 s");
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[test]
    fn the_reader_thread_publishes_what_the_file_holds() {
        let path = std::env::temp_dir().join(format!(
            "drv-quoter-steer-thread-test-{}.json",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let reader = SteerReader::start(path.clone(), Duration::from_millis(10)).expect("started");
        assert_eq!(reader.latest(), None);
        put(&path, DOC.as_bytes());
        wait_for("the document", || reader.latest().is_some());
        let first = first_doc();
        assert_eq!(reader.latest(), Some(first));
        assert_eq!(reader.drain(), vec![Note::Accepted(first)]);
        put(&path, b"{\"seq\": 8, \"bid\": ");
        let mut notes = Vec::new();
        wait_for("the refusal", || {
            notes.extend(reader.drain());
            !notes.is_empty()
        });
        assert!(matches!(notes.as_slice(), [Note::Refused(_)]), "{notes:?}");
        assert_eq!(reader.latest(), Some(first));
        std::fs::remove_file(&path).expect("removed");
        std::thread::sleep(Duration::from_millis(100));
        assert_eq!(reader.drain(), vec![]);
        assert_eq!(reader.latest(), Some(first));
    }

    #[test]
    fn the_steer_lines_carry_the_seq_and_the_reason() {
        let p = first_doc();
        let cfg = config::parse(include_str!("../config/ladder.toml")).expect("the ladder example");
        assert_eq!((cfg.requote_steps, cfg.min_action_gap_ms), (2, 2_000));
        let line = |requote_steps: u32, min_action_gap_ms: u64, range: Value| {
            json!({
                "ts": 5, "kind": "steer", "seq": 7,
                "bid": {"near": 1, "far": 8, "tilt": 10000, "count": 4, "budget": 2.5, "limit": null},
                "ask": {"near": 1, "far": 8, "tilt": 10000, "count": 4, "budget": 0.08, "limit": null},
                "requote_steps": requote_steps, "min_action_gap_ms": min_action_gap_ms,
                "requote_taken": null, "range": range, "stop_after": null,
            })
        };
        let no_limit = || json!({"min": null, "max": null});
        assert_eq!(steer_line(5, &p, &cfg), line(2, 2_000, no_limit()));
        let steps = Published {
            requote_steps: Some(3),
            ..p
        };
        assert_eq!(steer_line(5, &steps, &cfg), line(3, 2_000, no_limit()));
        let gap = Published {
            min_action_gap_ms: Some(0),
            ..p
        };
        assert_eq!(steer_line(5, &gap, &cfg), line(2, 0, no_limit()));
        let range = Published {
            range: Range {
                min: Some(56_000_000_000),
                max: None,
            },
            ..p
        };
        assert_eq!(
            steer_line(5, &range, &cfg),
            line(2, 2_000, json!({"min": 56.0, "max": null}))
        );
        let amounts = Published {
            stop_after: Some(StopAfter {
                id: 3,
                usdc: Some(600_000_000),
                sol: None,
            }),
            ..p
        };
        let taken = Published {
            requote_taken: Some(5_000),
            ..p
        };
        let mut with_taken = line(2, 2_000, no_limit());
        with_taken["requote_taken"] = json!(0.5);
        assert_eq!(steer_line(5, &taken, &cfg), with_taken);
        let mut with_amounts = line(2, 2_000, no_limit());
        with_amounts["stop_after"] = json!({"id": 3, "usdc": 600.0, "sol": null});
        assert_eq!(steer_line(5, &amounts, &cfg), with_amounts);
        assert_eq!(
            refused_line(5, "r"),
            json!({"ts": 5, "kind": "steer_refused", "reason": "r"})
        );
    }
}
