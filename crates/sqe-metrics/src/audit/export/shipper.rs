//! Background shipper that batches and delivers audit records, with
//! [`ShipperMetrics`] and configurable [`StartAt`] position.

use std::io::{BufRead, Seek, SeekFrom};
use std::path::PathBuf;
use std::sync::Arc;

use crate::audit::export::{ocsf_to_ship_record, LogShipExporter, SeqCursor, ShipRecord};
use crate::audit::SpoolCompactor;

/// Prometheus metric handles updated by the shipper on each pass.
///
/// All fields are `Option` so the shipper compiles and runs without a metrics
/// registry attached (e.g. in unit tests that do not wire Prometheus).
#[derive(Clone, Default)]
pub struct ShipperMetrics {
    /// `sqe_audit_export_records_total{status}` counter vec.
    pub records_total: Option<prometheus::IntCounterVec>,
    /// `sqe_audit_export_batch_failures_total` counter.
    pub batch_failures_total: Option<prometheus::IntCounter>,
    /// `sqe_audit_export_spool_lag_bytes` gauge.
    pub spool_lag_bytes: Option<prometheus::Gauge>,
    /// `sqe_audit_export_cursor_seq` gauge.
    pub cursor_seq: Option<prometheus::Gauge>,
    /// `sqe_audit_export_last_success_timestamp` gauge.
    pub last_success_timestamp: Option<prometheus::Gauge>,
    /// `sqe_audit_export_spool_dropped_records_total` counter.
    pub spool_dropped_records_total: Option<prometheus::IntCounter>,
}

/// Where to start reading on a fresh cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartAt {
    /// Begin shipping from `cursor.last()` = 0 (nothing previously shipped).
    Beginning,
    /// Scan the spool to its current tail seq and advance the cursor there
    /// WITHOUT shipping any backlog. Records written before this point are
    /// treated as already seen.
    Now,
}

/// Result of one `ship_once` pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShipOutcome {
    /// Number of records successfully exported.
    pub shipped: usize,
    /// The seq the cursor was advanced to (0 when nothing shipped or failed).
    pub advanced_to: u64,
    /// True when `export_batch` returned an error; cursor was NOT advanced.
    pub failed: bool,
}

/// Tails the OCSF JSONL spool, batches records, and exports them via
/// `LogShipExporter`. Advances the cursor ONLY after a successful export ack
/// (at-least-once guarantee).
pub struct OtlpLogShipper {
    spool_path: PathBuf,
    cursor: SeqCursor,
    exporter: Arc<dyn LogShipExporter>,
    batch_max: usize,
    /// Hard cap on the spool; see `enforce_cap`.
    max_spool_bytes: u64,
    /// Byte offset after the newline of the last successfully acked record.
    /// The next pass seeks here before reading.
    committed_offset: u64,
    /// Tracks whether we have already emitted a warning for the current
    /// threshold crossing so we don't spam. Resets when size drops below
    /// `max_spool_bytes`.
    spool_warn_emitted: bool,
    flush_interval_ms: u64,
    /// Optional Prometheus metric handles. `None` in tests and when the
    /// coordinator does not wire a registry (e.g. disabled path).
    metrics: ShipperMetrics,
    /// Empties the spool once fully shipped. `None` keeps the old grow-forever
    /// behaviour.
    compactor: Option<SpoolCompactor>,
    /// Spool size at which a drained spool is truncated.
    compact_at_bytes: u64,
}

/// Where to cut a spool that is over `cap`: the byte offset to keep from (on
/// a line boundary) and how many unshipped records the cut drops. `None`
/// when the spool is within the cap. Shipped bytes (`committed`) go first;
/// past them the cut runs until at most `cap / 2` bytes remain.
fn plan_trim(
    path: &std::path::Path,
    committed: u64,
    cap: u64,
    covers: impl Fn(u64) -> bool,
) -> std::io::Result<Option<(u64, u64)>> {
    let len = std::fs::metadata(path)?.len();
    if len <= cap {
        return Ok(None);
    }
    let mut cut = committed.min(len);
    let mut dropped = 0u64;
    if len - cut > cap {
        let mut reader = std::io::BufReader::new(std::fs::File::open(path)?);
        reader.seek(SeekFrom::Start(cut))?;
        let mut line = Vec::new();
        while len - cut > cap / 2 {
            line.clear();
            let n = reader.read_until(b'\n', &mut line)?;
            // Never cut into a line the writer has not finished.
            if n == 0 || !line.ends_with(b"\n") || cut + n as u64 > len {
                break;
            }
            cut += n as u64;
            let rec = std::str::from_utf8(&line)
                .ok()
                .and_then(|l| ocsf_to_ship_record(l.trim_end_matches('\n')));
            if rec.is_some_and(|r| !covers(r.seq)) {
                dropped += 1;
            }
        }
    }
    Ok((cut > 0).then_some((cut, dropped)))
}

/// A drained spool is truncated once it reaches this size. Small enough to
/// bound the disk, large enough that a busy coordinator is not taking the
/// writer lock for a truncate after every batch.
// ponytail: fixed threshold; make it a config key if 16 MiB is ever wrong.
const COMPACT_AT_BYTES: u64 = 16 * 1024 * 1024;

impl OtlpLogShipper {
    /// Create a new shipper.
    ///
    /// - `start_at = Now` with a fresh cursor: scan the spool to its current
    ///   tail seq and advance the cursor WITHOUT shipping (no backfill).
    /// - `start_at = Beginning` (or a non-fresh cursor): ship from
    ///   `cursor.last()`.
    pub fn new(
        spool_path: PathBuf,
        cursor_path: PathBuf,
        exporter: Arc<dyn LogShipExporter>,
        batch_max: usize,
        max_spool_bytes: u64,
        start_at: StartAt,
        flush_interval_ms: u64,
    ) -> Self {
        let cursor = SeqCursor::load(cursor_path, start_at == StartAt::Beginning);

        let mut cursor = cursor;
        let committed_offset = if start_at == StartAt::Now && cursor.fresh {
            // Cold-start "now": scan spool to EOF to find the tail offset and
            // the max seq already written. Advance the cursor so we do not
            // backfill old history.
            let (offset, max_seq) = Self::scan_to_tail(&spool_path);
            if let Some(max_seq) = max_seq {
                // Advance in-memory and on-disk so next pass starts after tail.
                let _ = cursor.advance_to(max_seq);
            }
            offset
        } else {
            // Beginning or resumed cursor: start from offset 0 and let the
            // seq filter skip records already acked by a previous run.
            0
        };

        OtlpLogShipper {
            spool_path,
            cursor,
            exporter,
            batch_max,
            max_spool_bytes,
            committed_offset,
            spool_warn_emitted: false,
            flush_interval_ms,
            metrics: ShipperMetrics::default(),
            compactor: None,
            compact_at_bytes: COMPACT_AT_BYTES,
        }
    }

    /// Truncate the spool whenever it is fully shipped and at least
    /// 16 MiB. Call before `run`.
    pub fn with_compactor(mut self, compactor: SpoolCompactor) -> Self {
        self.compactor = Some(compactor);
        self
    }

    /// Empty the spool if everything in it has been shipped. Only a pass that
    /// did not fail calls this, so `committed_offset` reflects acked records.
    fn maybe_compact(&mut self) {
        let Some(ref compactor) = self.compactor else {
            return;
        };
        // Cheap pre-check outside the writer lock; the compactor re-checks
        // under it.
        match std::fs::metadata(&self.spool_path) {
            Ok(m) if m.len() >= self.compact_at_bytes && m.len() == self.committed_offset => {}
            _ => return,
        }
        match compactor.compact_if_drained(self.committed_offset) {
            Ok(true) => {
                tracing::info!(
                    spool = %self.spool_path.display(),
                    bytes = self.committed_offset,
                    "audit spool fully shipped; truncated"
                );
                self.committed_offset = 0;
            }
            Ok(false) => {}
            Err(e) => tracing::warn!(err = %e, "audit shipper: spool compaction failed"),
        }
    }

    /// Hold the spool at `max_spool_bytes`. Shipped records go first; when
    /// that is not enough (a collector outage) the oldest unshipped records
    /// go too, down to half the cap so the next trim is far off. The spool
    /// is only the SIEM delivery buffer: the native audit log keeps every
    /// record, and a gap shows in the shipped `metadata.sequence`. Runs on
    /// every pass, failed or not, and never blocks a query.
    async fn enforce_cap(&mut self) {
        let size = match std::fs::metadata(&self.spool_path) {
            Ok(m) => m.len(),
            Err(_) => return,
        };
        if size <= self.max_spool_bytes {
            self.spool_warn_emitted = false;
            return;
        }
        let Some(compactor) = self.compactor.clone() else {
            if !self.spool_warn_emitted {
                tracing::warn!(
                    spool = %self.spool_path.display(),
                    size_bytes = size,
                    max_bytes = self.max_spool_bytes,
                    "audit spool exceeds size threshold; shipper may be lagging"
                );
                self.spool_warn_emitted = true;
            }
            return;
        };
        let path = self.spool_path.clone();
        let committed = self.committed_offset;
        let cap = self.max_spool_bytes;
        let last = self.cursor.last();
        let covered = self.cursor.covers(last).then_some(last);
        let trimmed = tokio::task::spawn_blocking(move || {
            let covers = |seq: u64| covered.is_some_and(|l| seq <= l);
            let Some((cut, dropped)) = plan_trim(&path, committed, cap, covers)? else {
                return Ok(None);
            };
            Ok::<_, std::io::Error>(compactor.trim_head(cut)?.then_some((cut, dropped)))
        })
        .await;
        match trimmed {
            Ok(Ok(Some((cut, dropped)))) => {
                self.committed_offset = self.committed_offset.saturating_sub(cut);
                if dropped > 0 {
                    if let Some(ref c) = self.metrics.spool_dropped_records_total {
                        c.inc_by(dropped);
                    }
                    if !self.spool_warn_emitted {
                        tracing::warn!(
                            spool = %self.spool_path.display(),
                            size_bytes = size,
                            max_bytes = cap,
                            dropped,
                            "audit spool over max_spool_bytes; dropped the oldest unshipped \
                             records (the native audit log still has them)"
                        );
                        self.spool_warn_emitted = true;
                    }
                }
            }
            Ok(Ok(None)) => {}
            Ok(Err(e)) => tracing::warn!(err = %e, "audit shipper: spool trim failed"),
            Err(e) => tracing::warn!(err = %e, "audit shipper: spool trim task failed"),
        }
    }

    /// Attach Prometheus metric handles. Call before `run`.
    ///
    /// When not called (or called with a default `ShipperMetrics`), the shipper
    /// operates normally but does not update any metrics.
    pub fn with_metrics(mut self, m: ShipperMetrics) -> Self {
        self.metrics = m;
        self
    }

    /// Scan the spool linearly to find the byte offset after the last complete
    /// line and the max seq seen. Returns `(offset, max_seq)`; `max_seq` is
    /// `None` when the spool holds no record (seq 0 is a real record).
    fn scan_to_tail(spool_path: &PathBuf) -> (u64, Option<u64>) {
        let file = match std::fs::File::open(spool_path) {
            Ok(f) => f,
            Err(_) => return (0, None),
        };
        let mut reader = std::io::BufReader::new(file);
        let mut max_seq: Option<u64> = None;
        let mut offset: u64 = 0;
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(n) => {
                    // Only count complete lines (those that end in '\n').
                    if line.ends_with('\n') {
                        if let Some(rec) = ocsf_to_ship_record(line.trim_end_matches('\n')) {
                            max_seq = Some(max_seq.map_or(rec.seq, |m| m.max(rec.seq)));
                        }
                        offset += n as u64;
                    }
                    // Incomplete last line: do not advance offset past it.
                }
                Err(_) => break,
            }
        }
        (offset, max_seq)
    }

    /// Perform one tail-batch-export-advance pass.
    ///
    /// Returns a `ShipOutcome`. The cursor advances ONLY when `export_batch`
    /// returns `Ok`. On error the cursor and `committed_offset` are unchanged.
    pub async fn ship_once(&mut self) -> ShipOutcome {
        self.enforce_cap().await;

        // Open the spool and seek to the committed offset.
        let file = match std::fs::File::open(&self.spool_path) {
            Ok(f) => f,
            Err(e) => {
                tracing::warn!(err = %e, "audit shipper: cannot open spool file");
                return ShipOutcome {
                    shipped: 0,
                    advanced_to: 0,
                    failed: true,
                };
            }
        };
        let mut reader = std::io::BufReader::new(file);
        if let Err(e) = reader.seek(SeekFrom::Start(self.committed_offset)) {
            tracing::warn!(err = %e, "audit shipper: seek failed");
            return ShipOutcome {
                shipped: 0,
                advanced_to: 0,
                failed: true,
            };
        }

        // Read complete lines (stop at a line without a trailing newline).
        let mut records: Vec<ShipRecord> = Vec::new();
        // The byte offset at the end of each candidate line, relative to the
        // spool file start.
        let mut candidate_offset = self.committed_offset;
        // The offset at the end of the last record that was actually added to
        // `records`.
        let mut last_record_offset = self.committed_offset;

        let mut line = String::new();
        loop {
            if records.len() >= self.batch_max {
                break;
            }
            line.clear();
            let n = match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) => {
                    tracing::warn!(err = %e, "audit shipper: read error");
                    break;
                }
            };

            // A line lacking a trailing newline is incomplete (half-written).
            // Do not consume it; leave it for the next pass.
            if !line.ends_with('\n') {
                break;
            }

            candidate_offset += n as u64;

            let trimmed = line.trim_end_matches('\n');
            match ocsf_to_ship_record(trimmed) {
                None => {
                    tracing::warn!(line = %trimmed, "audit shipper: failed to parse OCSF line; skipping");
                    // Advance offset past this garbled-but-complete line so we
                    // don't re-read it next pass.
                    last_record_offset = candidate_offset;
                }
                Some(rec) if self.cursor.covers(rec.seq) => {
                    // Already shipped (pre-cursor). Advance offset so we skip
                    // it efficiently on the next pass.
                    last_record_offset = candidate_offset;
                }
                Some(rec) => {
                    last_record_offset = candidate_offset;
                    records.push(rec);
                }
            }
        }

        if records.is_empty() {
            return ShipOutcome {
                shipped: 0,
                advanced_to: 0,
                failed: false,
            };
        }

        let max_seq = records.iter().map(|r| r.seq).max().unwrap_or(0);
        let count = records.len();

        match self.exporter.export_batch(&records).await {
            Ok(()) => {
                if let Err(e) = self.cursor.advance_to(max_seq) {
                    tracing::warn!(err = %e, "audit shipper: failed to advance cursor");
                }
                self.committed_offset = last_record_offset;
                ShipOutcome {
                    shipped: count,
                    advanced_to: max_seq,
                    failed: false,
                }
            }
            Err(e) => {
                tracing::warn!(err = %e, "audit shipper: export_batch failed; cursor not advanced");
                ShipOutcome {
                    shipped: 0,
                    advanced_to: 0,
                    failed: true,
                }
            }
        }
    }

    /// Run the shipping loop until `shutdown` is set to `true`.
    ///
    /// - Calls `ship_once` every `flush_interval_ms`.
    /// - If a full batch was shipped, runs immediately again (no sleep).
    /// - After a failed pass, backs off exponentially up to 60 seconds.
    pub async fn run(mut self, mut shutdown: tokio::sync::watch::Receiver<bool>) {
        let mut backoff_ms: u64 = 1_000;
        const MAX_BACKOFF_MS: u64 = 60_000;

        loop {
            // Check shutdown before starting the next pass.
            if *shutdown.borrow() {
                break;
            }

            let outcome = self.ship_once().await;
            if !outcome.failed {
                self.maybe_compact();
            }

            // Update Prometheus metrics after each pass.
            self.update_metrics(&outcome);

            if outcome.failed {
                tracing::warn!(
                    backoff_ms,
                    "audit shipper: export failed; backing off before retry"
                );
                let sleep_fut = tokio::time::sleep(std::time::Duration::from_millis(backoff_ms));
                tokio::select! {
                    _ = sleep_fut => {}
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() { break; }
                    }
                }
                backoff_ms = (backoff_ms * 2).min(MAX_BACKOFF_MS);
                continue;
            }

            // Reset backoff after a successful pass.
            backoff_ms = 1_000;

            // If a full batch was shipped, run immediately (may be more data).
            if outcome.shipped == self.batch_max {
                continue;
            }

            // Normal interval sleep.
            let sleep_fut =
                tokio::time::sleep(std::time::Duration::from_millis(self.flush_interval_ms));
            tokio::select! {
                _ = sleep_fut => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
            }
        }
    }

    /// Update Prometheus metrics from a `ShipOutcome`.
    fn update_metrics(&self, outcome: &ShipOutcome) {
        let m = &self.metrics;

        if outcome.failed {
            if let Some(ref c) = m.batch_failures_total {
                c.inc();
            }
            if let Some(ref cv) = m.records_total {
                cv.with_label_values(&["failure"]).inc_by(0);
            }
        } else if outcome.shipped > 0 {
            if let Some(ref cv) = m.records_total {
                cv.with_label_values(&["success"])
                    .inc_by(outcome.shipped as u64);
            }
            if let Some(ref g) = m.cursor_seq {
                g.set(outcome.advanced_to as f64);
            }
            if let Some(ref g) = m.last_success_timestamp {
                let ts = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64();
                g.set(ts);
            }
        }

        // Spool lag: file size minus committed offset.
        if let Some(ref g) = m.spool_lag_bytes {
            let lag = std::fs::metadata(&self.spool_path)
                .map(|m| m.len().saturating_sub(self.committed_offset) as f64)
                .unwrap_or(0.0);
            g.set(lag);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audit::{sample_query_event, to_ocsf};
    use async_trait::async_trait;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;
    use tempfile::tempdir;

    // ---------------------------------------------------------------------------
    // Test stub exporter
    // ---------------------------------------------------------------------------

    struct StubExporter {
        fail: AtomicBool,
        shipped: Mutex<Vec<u64>>,
    }

    impl StubExporter {
        fn new(fail: bool) -> Arc<Self> {
            Arc::new(Self {
                fail: AtomicBool::new(fail),
                shipped: Mutex::new(Vec::new()),
            })
        }
    }

    #[async_trait]
    impl LogShipExporter for StubExporter {
        async fn export_batch(&self, records: &[ShipRecord]) -> Result<(), String> {
            if self.fail.load(Ordering::SeqCst) {
                return Err("collector down".into());
            }
            self.shipped
                .lock()
                .unwrap()
                .extend(records.iter().map(|r| r.seq));
            Ok(())
        }
    }

    // ---------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------

    fn ocsf_line(seq: u64) -> String {
        let mut ev = sample_query_event();
        ev.integrity.seq = seq;
        serde_json::to_string(&to_ocsf(&ev)).unwrap()
    }

    fn write_spool(path: &std::path::Path, seqs: &[u64]) {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        for &seq in seqs {
            writeln!(f, "{}", ocsf_line(seq)).unwrap();
        }
    }

    fn make_shipper(
        spool: PathBuf,
        cursor_path: PathBuf,
        exporter: Arc<dyn LogShipExporter>,
        batch_max: usize,
        start_at: StartAt,
    ) -> OtlpLogShipper {
        OtlpLogShipper::new(
            spool,
            cursor_path,
            exporter,
            batch_max,
            u64::MAX, // max_spool_bytes: large so no warning in tests
            start_at,
            500, // flush_interval_ms
        )
    }

    // ---------------------------------------------------------------------------
    // PROOF TEST: outage freezes cursor, then replays without loss
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn outage_freezes_cursor_then_replays_without_loss() {
        let dir = tempdir().unwrap();
        let spool = dir.path().join("audit.jsonl");
        let cursor_path = dir.path().join("audit.cursor");

        write_spool(&spool, &[1, 2, 3, 4, 5]);

        let stub = StubExporter::new(true); // start failing
        let mut shipper = make_shipper(
            spool,
            cursor_path.clone(),
            stub.clone(),
            10,
            StartAt::Beginning,
        );

        // Pass 1: exporter is down; cursor must stay at 0.
        let o1 = shipper.ship_once().await;
        assert!(
            o1.failed,
            "ship_once must report failed when exporter is down"
        );
        // Reload the cursor from disk; it must still be 0 (never written).
        let disk_cursor = SeqCursor::load(cursor_path.clone(), true);
        assert_eq!(disk_cursor.last(), 0, "cursor frozen on outage");
        assert!(
            stub.shipped.lock().unwrap().is_empty(),
            "nothing should have been recorded as shipped during outage"
        );

        // Recover the exporter.
        stub.fail.store(false, Ordering::SeqCst);

        // Pass 2: should replay all 5 records in order and advance cursor to 5.
        let o2 = shipper.ship_once().await;
        assert!(!o2.failed, "ship_once must succeed after recovery");
        assert_eq!(o2.shipped, 5);
        assert_eq!(o2.advanced_to, 5);

        let seqs = stub.shipped.lock().unwrap().clone();
        assert_eq!(
            seqs,
            vec![1, 2, 3, 4, 5],
            "backlog shipped in order, no loss"
        );

        // Cursor on disk must now be 5.
        let disk_cursor2 = SeqCursor::load(cursor_path, true);
        assert_eq!(disk_cursor2.last(), 5, "cursor advanced after ack");
    }

    /// A logger writing both the native audit log and the export spool, with
    /// `n` events already flushed to both.
    fn logger_with_spool(
        dir: &std::path::Path,
        n: usize,
    ) -> (Arc<crate::audit::AuditLogger>, PathBuf, PathBuf) {
        let native = dir.join("audit.jsonl");
        let spool = dir.join("audit.spool.jsonl");
        let logger = Arc::new(
            crate::audit::AuditLogger::with_config(
                native.to_str().unwrap(),
                crate::audit::AuditFormat::Native,
            )
            .unwrap()
            .with_export_spool(spool.to_str().unwrap())
            .unwrap(),
        );
        for _ in 0..n {
            logger.log_event(sample_query_event());
        }
        logger.flush();
        (logger, native, spool)
    }

    fn line_count(path: &std::path::Path) -> usize {
        std::fs::read_to_string(path).unwrap().lines().count()
    }

    /// The spool is the SIEM delivery buffer, not the audit log of record. A
    /// collector outage must not let it fill the disk: past `max_spool_bytes`
    /// the oldest unshipped records go, they are counted, the writer keeps
    /// writing into the trimmed spool, and the newest records replay in order
    /// once the collector returns. The native audit log keeps all of them
    /// (#816).
    #[tokio::test]
    async fn outage_past_max_spool_bytes_drops_the_oldest_and_replays_the_rest() {
        const N: usize = 200;
        const M: usize = 10;
        let dir = tempdir().unwrap();
        let cursor_path = dir.path().join("audit.cursor");
        let (logger, native, spool) = logger_with_spool(dir.path(), N);
        let cap = std::fs::metadata(&spool).unwrap().len() / 4;

        let dropped = prometheus::IntCounter::new("dropped", "dropped").unwrap();
        let stub = StubExporter::new(true);
        let mut shipper = OtlpLogShipper::new(
            spool.clone(),
            cursor_path.clone(),
            stub.clone(),
            3,
            cap,
            StartAt::Beginning,
            500,
        )
        .with_compactor(logger.spool_compactor(spool.to_str().unwrap()))
        .with_metrics(ShipperMetrics {
            spool_dropped_records_total: Some(dropped.clone()),
            ..Default::default()
        });

        for _ in 0..5 {
            assert!(shipper.ship_once().await.failed);
        }
        let kept = line_count(&spool);
        assert!(
            std::fs::metadata(&spool).unwrap().len() <= cap,
            "the spool is held under max_spool_bytes during the outage"
        );
        assert!(kept > 0, "the newest records stay");
        assert_eq!(dropped.get() as usize, N - kept, "every drop is counted");
        assert_eq!(SeqCursor::load(cursor_path.clone(), true).last(), 0);

        // The writer was moved onto the trimmed file and still lands there.
        for _ in 0..M {
            logger.log_event(sample_query_event());
        }
        logger.flush();
        assert_eq!(line_count(&spool), kept + M);

        stub.fail.store(false, Ordering::SeqCst);
        for _ in 0..200 {
            let outcome = shipper.ship_once().await;
            assert!(!outcome.failed);
            if outcome.shipped == 0 {
                break;
            }
        }
        let first = (N - kept) as u64;
        let expected: Vec<u64> = (first..(N + M) as u64).collect();
        assert_eq!(
            *stub.shipped.lock().unwrap(),
            expected,
            "the newest records replay in order, once each"
        );
        assert_eq!(
            line_count(&native),
            N + M,
            "the native audit log keeps every record"
        );
    }

    /// Over the cap, shipped records are cut before any unshipped one: when
    /// that alone brings the spool under the cap nothing is counted as dropped.
    #[tokio::test]
    async fn spool_over_cap_drops_shipped_records_first() {
        const N: usize = 50;
        let dir = tempdir().unwrap();
        let (logger, _native, spool) = logger_with_spool(dir.path(), N);
        let len = std::fs::metadata(&spool).unwrap().len();

        let dropped = prometheus::IntCounter::new("dropped", "dropped").unwrap();
        let stub = StubExporter::new(false);
        let mut shipper = OtlpLogShipper::new(
            spool.clone(),
            dir.path().join("audit.cursor"),
            stub.clone(),
            N,
            len, // the three records written after the first pass cross it
            StartAt::Beginning,
            500,
        )
        .with_compactor(logger.spool_compactor(spool.to_str().unwrap()))
        .with_metrics(ShipperMetrics {
            spool_dropped_records_total: Some(dropped.clone()),
            ..Default::default()
        });
        assert_eq!(shipper.ship_once().await.shipped, N);

        for _ in 0..3 {
            logger.log_event(sample_query_event());
        }
        logger.flush();
        stub.fail.store(true, Ordering::SeqCst);
        assert!(shipper.ship_once().await.failed);
        assert_eq!(line_count(&spool), 3, "only the shipped records were cut");
        assert_eq!(dropped.get(), 0);

        stub.fail.store(false, Ordering::SeqCst);
        assert_eq!(shipper.ship_once().await.shipped, 3);
        let shipped = stub.shipped.lock().unwrap().clone();
        assert_eq!(shipped, (0..(N + 3) as u64).collect::<Vec<_>>());
    }

    // ---------------------------------------------------------------------------
    // TEST: restart resumes from cursor; no gap, no duplicate
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn restart_resumes_from_cursor_no_gap() {
        let dir = tempdir().unwrap();
        let spool = dir.path().join("audit.jsonl");
        let cursor_path = dir.path().join("audit.cursor");

        write_spool(&spool, &[1, 2, 3]);

        let stub = StubExporter::new(false);
        let mut shipper = make_shipper(
            spool.clone(),
            cursor_path.clone(),
            stub.clone(),
            10,
            StartAt::Beginning,
        );

        // Ship 1..=3 successfully.
        let o1 = shipper.ship_once().await;
        assert!(!o1.failed);
        assert_eq!(o1.shipped, 3);
        assert_eq!(o1.advanced_to, 3);

        // Drop the shipper (simulates process restart).
        drop(shipper);

        // Append records 4 and 5 to the spool.
        write_spool(&spool, &[4, 5]);

        // New shipper over the same cursor; cursor.last() == 3 (non-fresh).
        let stub2 = StubExporter::new(false);
        let mut shipper2 = make_shipper(
            spool,
            cursor_path.clone(),
            stub2.clone(),
            10,
            StartAt::Beginning,
        );

        let o2 = shipper2.ship_once().await;
        assert!(!o2.failed);
        assert_eq!(
            o2.shipped, 2,
            "only records 4 and 5 should be shipped on resume"
        );

        let seqs = stub2.shipped.lock().unwrap().clone();
        assert_eq!(seqs, vec![4, 5], "no re-shipment of already-acked records");

        let disk_cursor = SeqCursor::load(cursor_path, true);
        assert_eq!(disk_cursor.last(), 5);
    }

    // ---------------------------------------------------------------------------
    // TEST: StartAt::Now with a fresh cursor does NOT backfill existing records;
    //       a record appended AFTER construction IS shipped on the next pass.
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn start_at_now_table() {
        // (label, backlog seqs, seq appended after construction)
        let cases: [(&str, &[u64], u64); 2] = [
            // The "backlog" is seqs 1, 2, 3.
            (
                "start_at_now_fresh_cursor_no_backfill_then_ships_new",
                &[1, 2, 3],
                4,
            ),
            // Cold start over a spool holding only seq 0: that record is
            // backlog and must not ship.
            ("start_at_now_skips_a_lone_seq_zero_backlog", &[0], 1),
        ];
        let mut failures = Vec::new();
        for (label, backlog, new_seq) in cases {
            let dir = tempdir().unwrap();
            let spool = dir.path().join("audit.jsonl");
            let cursor_path = dir.path().join("audit.cursor");
            write_spool(&spool, backlog);

            let stub = StubExporter::new(false);
            let mut shipper = make_shipper(
                spool.clone(),
                cursor_path.clone(),
                stub.clone(),
                10,
                StartAt::Now,
            );

            // First pass: cursor was fresh + StartAt::Now, so the backlog is
            // NOT shipped.
            let o1 = shipper.ship_once().await;
            if o1.failed || o1.shipped != 0 || !stub.shipped.lock().unwrap().is_empty() {
                failures.push(format!(
                    "{label}: first pass must not fail nor backfill (failed {}, shipped {})",
                    o1.failed, o1.shipped
                ));
            }

            // Append a new record AFTER the shipper was constructed.
            write_spool(&spool, &[new_seq]);

            // Second pass: only the new record should be shipped.
            let o2 = shipper.ship_once().await;
            if o2.failed || o2.shipped != 1 || o2.advanced_to != new_seq {
                failures.push(format!(
                    "{label}: second pass got failed {} shipped {} advanced_to {}, want shipped 1 advanced_to {new_seq}",
                    o2.failed, o2.shipped, o2.advanced_to
                ));
            }
            let seqs = stub.shipped.lock().unwrap().clone();
            if seqs != vec![new_seq] {
                failures.push(format!("{label}: shipped {seqs:?}, want only [{new_seq}]"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    // ---------------------------------------------------------------------------
    // TEST: half-written last line is NOT shipped this pass
    // ---------------------------------------------------------------------------

    #[tokio::test]
    async fn tail_ignores_half_written_last_line() {
        let dir = tempdir().unwrap();
        let spool = dir.path().join("audit.jsonl");
        let cursor_path = dir.path().join("audit.cursor");

        // Write seq 1 as a complete line.
        write_spool(&spool, &[1]);

        // Append seq 2 WITHOUT a trailing newline (simulates a partial write).
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&spool)
                .unwrap();
            write!(f, "{}", ocsf_line(2)).unwrap(); // no writeln! -> no '\n'
        }

        let stub = StubExporter::new(false);
        let mut shipper = make_shipper(spool, cursor_path, stub.clone(), 10, StartAt::Beginning);

        let o = shipper.ship_once().await;
        assert!(!o.failed);
        assert_eq!(o.shipped, 1, "only the complete line (seq 1) should ship");
        assert_eq!(o.advanced_to, 1);

        let seqs = stub.shipped.lock().unwrap().clone();
        assert_eq!(seqs, vec![1], "seq 2 (incomplete line) must not be shipped");
    }

    /// The chain's first record is seq 0. A fresh cursor must ship it; a
    /// restarted shipper whose cursor says 0 must not ship it again.
    #[tokio::test]
    async fn first_record_seq_zero_ships_once() {
        let dir = tempdir().unwrap();
        let spool = dir.path().join("audit.jsonl");
        let cursor_path = dir.path().join("audit.cursor");
        write_spool(&spool, &[0, 1]);

        let stub = StubExporter::new(false);
        let mut s = make_shipper(
            spool.clone(),
            cursor_path.clone(),
            stub.clone(),
            10,
            StartAt::Beginning,
        );
        assert_eq!(s.ship_once().await.shipped, 2);
        assert_eq!(*stub.shipped.lock().unwrap(), vec![0, 1]);

        let stub2 = StubExporter::new(false);
        let mut s2 = make_shipper(spool, cursor_path, stub2.clone(), 10, StartAt::Beginning);
        assert_eq!(s2.ship_once().await.shipped, 0, "restart must not reship");
    }

    // ---------------------------------------------------------------------------
    // PROOF TEST: compaction under a live writer loses and duplicates nothing
    // ---------------------------------------------------------------------------

    /// A real `AuditLogger` writer thread appends while the shipper ships and
    /// truncates the drained spool on every pass (threshold 1 byte). Every seq
    /// the chain stamped must arrive exactly once, and the spool must actually
    /// have been truncated along the way.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn compaction_under_live_writer_ships_every_record_once() {
        const N: u64 = 2_000;
        let dir = tempdir().unwrap();
        let native = dir.path().join("audit.jsonl");
        let spool = dir.path().join("audit.spool.jsonl");
        let cursor_path = dir.path().join("audit.cursor");

        let logger = Arc::new(
            crate::audit::AuditLogger::with_config(
                native.to_str().unwrap(),
                crate::audit::AuditFormat::Native,
            )
            .unwrap()
            .with_export_spool(spool.to_str().unwrap())
            .unwrap(),
        );
        let stub = StubExporter::new(false);
        let mut shipper = make_shipper(
            spool.clone(),
            cursor_path,
            stub.clone(),
            50,
            StartAt::Beginning,
        )
        .with_compactor(logger.spool_compactor(spool.to_str().unwrap()));
        shipper.compact_at_bytes = 1;

        let writer = {
            let logger = Arc::clone(&logger);
            std::thread::spawn(move || {
                for i in 0..N {
                    logger.log_event(sample_query_event());
                    if i % 97 == 0 {
                        logger.flush();
                    }
                }
                logger.flush();
            })
        };

        let mut truncations = 0;
        let mut idle_passes = 0;
        while idle_passes < 3 {
            let o = shipper.ship_once().await;
            assert!(!o.failed);
            let before = shipper.committed_offset;
            shipper.maybe_compact();
            if before > 0 && shipper.committed_offset == 0 {
                truncations += 1;
            }
            if o.shipped == 0 && writer.is_finished() {
                logger.flush();
                idle_passes += 1;
            } else {
                idle_passes = 0;
            }
        }
        writer.join().unwrap();

        let mut seqs = stub.shipped.lock().unwrap().clone();
        let total = seqs.len();
        seqs.sort_unstable();
        seqs.dedup();
        assert_eq!(seqs.len(), total, "no record may ship twice");
        // The chain stamps 0..N, and every one of them ships, seq 0 included.
        let expected: Vec<u64> = (0..N).collect();
        assert_eq!(seqs, expected, "every stamped record ships exactly once");
        assert!(truncations > 0, "the spool was never compacted");
    }
}
