//! The run's directory, `runs/<UTC timestamp>/`, and its line files:
//! `events.jsonl`, `fills.jsonl`, `equity.jsonl`; `summary.json` at exit.
//! Lines go through a bounded queue to a writer thread, which writes and
//! flushes each: the strategy's thread never waits on the disk. A full queue
//! drops the line and counts it, and so does a write that fails.

use std::fs::File;
use std::io::{LineWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, Sender, SyncSender, TrySendError};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::Value;

/// Lines the queue holds.
pub const QUEUE_LINES: usize = 16_384;
/// How long the process waits at exit for the writer to write and flush
/// what is queued.
pub const CLOSE_WAIT: Duration = Duration::from_secs(60);
/// The writer's poll of the closing flag while the queue is empty.
const WRITER_POLL: Duration = Duration::from_millis(100);

/// `unix_ns` as `YYYYMMDDTHHMMSSZ`, UTC.
#[must_use]
pub fn utc_stamp(unix_ns: u64) -> String {
    let secs = unix_ns / 1_000_000_000;
    let (days, rem) = ((secs / 86_400) as i64, secs % 86_400);
    // Civil date of a day count (H. Hinnant, `civil_from_days`).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}T{:02}{:02}{:02}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

/// The three line files.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Target {
    Events,
    Fills,
    Equity,
}

const NAMES: [&str; 3] = ["events.jsonl", "fills.jsonl", "equity.jsonl"];

impl Target {
    fn index(self) -> usize {
        match self {
            Self::Events => 0,
            Self::Fills => 1,
            Self::Equity => 2,
        }
    }
}

/// The strategy's side: it queues lines.
pub struct RunLog {
    dir: PathBuf,
    tx: SyncSender<(Target, String)>,
    dropped: Arc<AtomicU64>,
}

/// The process's side: it closes the writer at exit.
pub struct Writer {
    closing: Arc<AtomicBool>,
    done: Receiver<()>,
    handle: Option<JoinHandle<()>>,
    dropped: Arc<AtomicU64>,
    /// A write or a flush failed.
    failed: Arc<AtomicBool>,
}

impl RunLog {
    /// Creates `<root>/<utc_stamp(now)>/` and its three line files, and
    /// starts the writer. `Err` when the directory exists.
    pub fn create(root: &Path, now_ns: u64) -> anyhow::Result<(Self, Writer)> {
        let dir = root.join(utc_stamp(now_ns));
        std::fs::create_dir_all(root)?;
        std::fs::create_dir(&dir)
            .map_err(|e| anyhow::anyhow!("cannot create {}: {e}", dir.display()))?;
        let open = |name: &str| -> anyhow::Result<LineWriter<File>> {
            let path = dir.join(name);
            let file = File::create(&path)
                .map_err(|e| anyhow::anyhow!("cannot create {}: {e}", path.display()))?;
            Ok(LineWriter::new(file))
        };
        let files = [open(NAMES[0])?, open(NAMES[1])?, open(NAMES[2])?];
        start(dir, files)
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    pub fn event(&mut self, line: &Value) {
        self.send(Target::Events, line);
    }

    pub fn fill(&mut self, line: &Value) {
        self.send(Target::Fills, line);
    }

    pub fn equity(&mut self, line: &Value) {
        self.send(Target::Equity, line);
    }

    /// Queues `line`; never waits. A full queue (or a writer gone) drops
    /// it, counted.
    fn send(&self, target: Target, line: &Value) {
        match self.tx.try_send((target, line.to_string())) {
            Ok(()) => {}
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

impl Writer {
    /// Lines dropped so far: the queue was full (or the writer gone), or
    /// the line's write failed.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Has the writer write and flush what is queued and end, waiting at
    /// most `wait`; `true` when it did and no write or flush failed.
    pub fn close(&mut self, wait: Duration) -> bool {
        self.closing.store(true, Ordering::Release);
        let ended = self.done.recv_timeout(wait).is_ok();
        if ended {
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
        ended && !self.failed.load(Ordering::Acquire)
    }
}

/// The run log over `files` (events, fills, equity) of `dir`: the queue and
/// the writer thread.
fn start<W: Write + Send + 'static>(
    dir: PathBuf,
    files: [W; 3],
) -> anyhow::Result<(RunLog, Writer)> {
    let (tx, rx) = sync_channel(QUEUE_LINES);
    let (done_tx, done) = std::sync::mpsc::channel();
    let closing = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicU64::new(0));
    let failed = Arc::new(AtomicBool::new(false));
    let lost = Lost {
        dropped: dropped.clone(),
        failed: failed.clone(),
    };
    let flag = closing.clone();
    let handle = std::thread::Builder::new()
        .name("drv-quoter-runlog".to_owned())
        .spawn(move || write_loop(&rx, files, &flag, &done_tx, &lost))
        .map_err(|e| anyhow::anyhow!("run log writer: {e}"))?;
    Ok((
        RunLog {
            dir,
            tx,
            dropped: dropped.clone(),
        },
        Writer {
            closing,
            done,
            handle: Some(handle),
            dropped,
            failed,
        },
    ))
}

/// Where the writer counts what it could not write.
struct Lost {
    dropped: Arc<AtomicU64>,
    failed: Arc<AtomicBool>,
}

/// The writer: each queued line to its file, until closing and the queue
/// empty (or every sender gone); then a flush.
fn write_loop<W: Write>(
    rx: &Receiver<(Target, String)>,
    mut files: [W; 3],
    closing: &AtomicBool,
    done: &Sender<()>,
    lost: &Lost,
) {
    loop {
        if closing.load(Ordering::Acquire) {
            while let Ok((target, line)) = rx.try_recv() {
                write_line(&mut files, target, &line, lost);
            }
            break;
        }
        match rx.recv_timeout(WRITER_POLL) {
            Ok((target, line)) => write_line(&mut files, target, &line, lost),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
    for (file, name) in files.iter_mut().zip(NAMES) {
        if let Err(e) = file.flush() {
            log::error!("cannot flush {name}: {e}");
            lost.failed.store(true, Ordering::Release);
        }
    }
    let _ = done.send(());
}

/// A failed write is logged and counted as a dropped line, not fatal: the
/// run keeps its exit path.
fn write_line<W: Write>(files: &mut [W; 3], target: Target, line: &str, lost: &Lost) {
    let i = target.index();
    if let Err(e) = writeln!(files[i], "{line}") {
        log::error!("cannot write {}: {e}", NAMES[i]);
        lost.dropped.fetch_add(1, Ordering::Relaxed);
        lost.failed.store(true, Ordering::Release);
    }
}

/// Writes `<dir>/summary.json`.
pub fn write_summary(dir: &Path, summary: &Value) -> anyhow::Result<()> {
    let path = dir.join("summary.json");
    let text = serde_json::to_string_pretty(summary)?;
    std::fs::write(&path, text + "\n")
        .map_err(|e| anyhow::anyhow!("cannot write {}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const S: u64 = 1_000_000_000;

    #[test]
    fn the_stamp_is_the_utc_date_and_time() {
        assert_eq!(utc_stamp(0), "19700101T000000Z");
        assert_eq!(utc_stamp(951_782_400 * S), "20000229T000000Z");
        assert_eq!(
            utc_stamp(1_796_849_167 * S + 999_999_999),
            "20261209T204607Z"
        );
        assert_eq!(utc_stamp(4_107_628_799 * S), "21000301T235959Z");
    }

    #[test]
    fn a_full_queue_drops_the_line_and_counts_it_without_waiting() {
        // A queue of two that nothing drains: a writer stalled on the disk.
        let (tx, rx) = sync_channel(2);
        let dropped = Arc::new(AtomicU64::new(0));
        let mut log = RunLog {
            dir: PathBuf::new(),
            tx,
            dropped: dropped.clone(),
        };
        for i in 0..5 {
            log.event(&json!({ "i": i }));
        }
        assert_eq!(dropped.load(Ordering::Relaxed), 3);
        let queued: Vec<String> = rx.try_iter().map(|(_, l)| l).collect();
        assert_eq!(queued, vec![r#"{"i":0}"#, r#"{"i":1}"#]);
        // The writer gone: dropped too.
        drop(rx);
        log.fill(&json!({}));
        assert_eq!(dropped.load(Ordering::Relaxed), 4);
    }

    /// A file that refuses every write and every flush.
    struct Broken;

    impl Write for Broken {
        fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::StorageFull.into())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Err(std::io::ErrorKind::StorageFull.into())
        }
    }

    #[test]
    fn a_line_that_fails_to_write_is_dropped_and_the_close_says_not_flushed() {
        let (mut log, mut writer) =
            start(PathBuf::new(), [Broken, Broken, Broken]).expect("started");
        log.event(&json!({"e": 1}));
        log.fill(&json!({"f": 1}));
        assert!(!writer.close(Duration::from_secs(30)), "flushed");
        assert_eq!(writer.dropped(), 2);
    }

    #[test]
    fn the_writer_writes_every_queued_line_to_its_file_by_the_close() {
        let root = std::env::temp_dir().join(format!(
            "drv-quoter-runlog-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
        ));
        let (mut log, mut writer) = RunLog::create(&root, 0).expect("created");
        for i in 0..100 {
            log.event(&json!({ "e": i }));
        }
        log.fill(&json!({"f": 1}));
        log.equity(&json!({"q": 1}));
        assert!(writer.close(Duration::from_secs(30)));
        assert_eq!(writer.dropped(), 0);
        let read = |name: &str| std::fs::read_to_string(log.dir().join(name)).expect("read");
        let events = read("events.jsonl");
        assert_eq!(events.lines().count(), 100);
        assert_eq!(events.lines().last(), Some(r#"{"e":99}"#));
        assert_eq!(read("fills.jsonl"), "{\"f\":1}\n");
        assert_eq!(read("equity.jsonl"), "{\"q\":1}\n");
        let _ = std::fs::remove_dir_all(&root);
    }
}
