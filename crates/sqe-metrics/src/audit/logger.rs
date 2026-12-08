//! Builds [`AuditEntry`] records from engine activity, including the
//! `query_hash` helper used to reference a statement without storing its text.

use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use chrono::DateTime;
use prometheus::IntCounterVec;
use serde::{Deserialize, Serialize};
use tracing::info;

use super::chain::HashChain;
use super::event::{
    Actor, AuditEvent, AuditKind, Integrity, Outcome, PolicyAudit, QueryInfo, QueryStats, Timing,
};
use super::redact::{mask_gdpr_columns, redact_pii, strip_sql_literals, GdprIdentifierMode};
use super::sink::{AuditFormat, AuditSink, NativeJsonlSink, OcsfJsonlSink};
use super::tag_lookup::TagLookup;

/// Snapshot of GDPR masking config captured from the writer thread per recv.
///
/// Tuple: `(gdpr_tags, identifier_mode, salt, lookup)`. Kept as a type alias
/// so the complex type appears once rather than at every function boundary.
type GdprSnap = (Vec<String>, GdprIdentifierMode, String, Arc<dyn TagLookup>);

/// Configuration for GDPR-tag masking on the audit writer thread.
///
/// Held behind `Arc<Mutex<Option<GdprConfig>>>` so the builder method
/// `with_gdpr` can set it after the worker thread has already been spawned.
/// The worker reads a snapshot on each event batch; there is no hot-path
/// lock contention because tag config is write-once at startup.
struct GdprConfig {
    /// Tag labels that mark a column as GDPR-sensitive. A column whose tag set
    /// intersects this list will have its identifier (and adjacent literals)
    /// masked before the event reaches the chain.
    tags: Vec<String>,
    /// How tagged identifiers are represented after masking.
    mode: GdprIdentifierMode,
    /// Stable per-deployment salt used by `Tokenize` mode. Not secret-grade;
    /// it makes tokens correlatable across log lines within a deployment but
    /// will differ across restarts when derived at startup.
    salt: String,
    /// Tag lookup backend. The coordinator wires `AuditTagAdapter` wrapping
    /// `CacheTagSource`; tests inject a stub.
    lookup: Arc<dyn TagLookup>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    pub timestamp: String,
    pub username: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// SHA-256 hash of normalised SQL (whitespace-collapsed, uppercase keywords).
    pub query_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_text: Option<String>,
    /// Byte length of `query_text`, set when `omit_query_text` left the text out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_text_len: Option<usize>,
    pub statement_type: String,
    pub duration_ms: u64,
    pub rows_returned: usize,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_ip: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tables_touched: Vec<String>,

    // --- Policy-decision fields (issue: no-policy-decision-audit) ---
    // Populated from the `PolicySummary` the enforcer returns. `serde(default)`
    // so existing call sites and log consumers that don't set them keep working,
    // and a deny-all (zero rows) is no longer indistinguishable from a
    // legitimate empty result.
    /// Count of row-filter expressions injected by policy (excludes the
    /// deny-all sentinel; a deny is reflected in `policy_denied`).
    #[serde(default)]
    pub row_filters_applied: usize,
    /// Columns masked by policy (sorted names).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns_masked: Vec<String>,
    /// Columns restricted/dropped by policy (sorted names).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns_restricted: Vec<String>,
    /// True when at least one scanned table was denied (deny-all row filter:
    /// resolve failure, breaker-open, unknown-tag state, or fully-restricted).
    #[serde(default)]
    pub policy_denied: bool,
}

/// Compute SHA-256 hash of normalised SQL (whitespace-collapsed, uppercase keywords).
pub fn query_hash(sql: &str) -> String {
    use sha2::{Digest, Sha256};
    let normalised: String = sql
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_uppercase();
    let hash = Sha256::digest(normalised.as_bytes());
    hex::encode(hash)
}

/// [`query_hash`] of the statement with its string and numeric literals
/// replaced by placeholders ([`super::strip_sql_literals`]), so
/// `WHERE id = 1` and `WHERE id = 2` share one fingerprint. Groups the
/// history of one query shape without keeping any of its values.
pub fn query_fingerprint(sql: &str) -> String {
    query_hash(&super::strip_sql_literals(sql))
}

/// Compute a chain hash over raw bytes: `sha256(prev_hash || body_bytes)`.
///
/// Used to chain legacy `AuditEntry` records without converting them to `AuditEvent`.
pub(crate) fn chain_hash_raw(prev_hash: &str, body: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.as_bytes());
    hasher.update(body);
    hex::encode(hasher.finalize())
}

/// Inject an `Integrity` block into a serialized JSON object string.
///
/// Expects `json` to be a `{...}` object. Strips the closing `}`, appends
/// `,"integrity":{...}}`. If `json` is empty or malformed, appends the
/// integrity as a standalone object (best-effort, never panics).
fn inject_integrity(json: &str, integrity: &Integrity) -> String {
    let integrity_json = match serde_json::to_string(integrity) {
        Ok(s) => s,
        Err(_) => return json.to_string(),
    };
    let trimmed = json.trim_end();
    if let Some(body) = trimmed.strip_suffix('}') {
        format!("{body},\"integrity\":{integrity_json}}}")
    } else {
        // Malformed JSON: append best-effort.
        format!("{json},\"integrity\":{integrity_json}")
    }
}

/// Convert a (pre-redacted) `AuditEntry` to the canonical `AuditEvent` type.
///
/// Used by `log_event` paths that need the structured event. The legacy `log()`
/// path preserves the flat `AuditEntry` JSON format.
///
/// Mapping notes:
/// - `timestamp: String` parsed as RFC-3339; falls back to `Utc::now()` on failure.
/// - `status: String` "success" -> `Outcome::Success`; anything else -> `Outcome::Failure`.
/// - `tables_touched: Vec<String>` has no exact target in the structured event model.
///   The field is noted but currently dropped from the AuditEvent representation.
///   It will be wired into `resources` in a follow-up task.
impl From<AuditEntry> for AuditEvent {
    fn from(e: AuditEntry) -> Self {
        let time = DateTime::parse_from_rfc3339(&e.timestamp)
            .map(|dt| dt.with_timezone(&chrono::Utc))
            .unwrap_or_else(|_| chrono::Utc::now());

        let outcome = if e.status.eq_ignore_ascii_case("success") {
            Outcome::Success
        } else {
            Outcome::Failure {
                error_type: Some(e.status.clone()),
                error_code: None,
                message: None,
            }
        };

        let policy = if e.row_filters_applied > 0
            || !e.columns_masked.is_empty()
            || !e.columns_restricted.is_empty()
            || e.policy_denied
        {
            Some(PolicyAudit {
                row_filters_applied: e.row_filters_applied,
                columns_masked: e.columns_masked,
                columns_restricted: e.columns_restricted,
                denied: e.policy_denied,
            })
        } else {
            None
        };

        AuditEvent {
            time,
            kind: AuditKind::Query,
            actor: Actor {
                username: e.username,
                ..Default::default()
            },
            outcome,
            resources: Vec::new(),
            policy,
            timing: Some(Timing {
                duration_ms: e.duration_ms,
                ..Default::default()
            }),
            stats: Some(QueryStats {
                rows_returned: e.rows_returned,
                ..Default::default()
            }),
            query: Some(QueryInfo {
                text: e.query_text,
                query_hash: e.query_hash,
                statement_type: e.statement_type,
                text_len: e.query_text_len,
                query_fingerprint: None,
            }),
            session_id: e.session_id,
            client_ip: e.client_ip,
            trace_id: None,
            query_id: None,
            transaction: None,
            session: None,
            tag_change: None,
            integrity: Integrity::default(),
        }
    }
}

/// What the logger does when the writer queue is full or the writer is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditFailMode {
    /// Drop the event, increment `sqe_audit_events_dropped_total`, keep serving.
    Open,
    /// Surface the failure to the caller so QueryHandler can refuse the statement.
    Closed,
}

impl AuditFailMode {
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "closed" => Self::Closed,
            _ => Self::Open,
        }
    }
}

/// Construction knobs for [`AuditLogger::with_options`].
#[derive(Clone)]
pub struct AuditLoggerOptions {
    pub queue_capacity: usize,
    pub fail_mode: AuditFailMode,
    pub dropped: Option<IntCounterVec>,
    pub rotation: AuditRotation,
    pub privacy: AuditPrivacy,
}

impl Default for AuditLoggerOptions {
    fn default() -> Self {
        Self {
            queue_capacity: default_audit_queue_capacity(),
            fail_mode: AuditFailMode::Open,
            dropped: None,
            rotation: AuditRotation::default(),
            privacy: AuditPrivacy::default(),
        }
    }
}

/// Fields a deployment keeps out of the audit log altogether. Applied before
/// the record is queued, so the hash chain covers the record as written and
/// the verifier needs nothing extra. The query hash and statement type stay,
/// so repeated statements still correlate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuditPrivacy {
    /// Drop the SQL text; keep its byte length in `text_len`.
    pub omit_query_text: bool,
    /// Drop the actor's email and roles; keep the username and subject.
    pub omit_actor_identity: bool,
}

impl AuditPrivacy {
    fn apply(&self, event: &mut AuditEvent) {
        if self.omit_query_text {
            if let Some(q) = event.query.as_mut() {
                if let Some(text) = q.text.take() {
                    q.text_len = Some(text.len());
                }
            }
        }
        if self.omit_actor_identity {
            event.actor.email = None;
            event.actor.roles.clear();
        }
    }
}

/// Size-based rotation of the audit files. The default never rotates.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AuditRotation {
    /// Rotate once the native or OCSF file reaches this size. 0 = never.
    pub max_file_bytes: u64,
    /// Rotated generations to keep. 0 = keep all.
    pub max_files: usize,
    /// Free-space floor on the audit volume. Below it, the oldest rotated
    /// generations are deleted (never the newest) until it is met again.
    /// 0 = never delete for space.
    pub min_free_bytes: u64,
}

/// Delete one rotated generation, native and OCSF.
fn delete_generation(native: &std::path::Path, ocsf: &std::path::Path, generation: u64) {
    for p in [
        rotated_path(native, generation),
        rotated_path(ocsf, generation),
    ] {
        match std::fs::remove_file(&p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!(
                path = %p.display(),
                err = %e,
                "AUDIT: cannot delete rotated file"
            ),
        }
    }
}

/// How often the writer checks the free-space floor.
const SPACE_CHECK_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// Deleting audit history is a last resort: only when the volume is about
/// to fill, oldest first, and never the newest rotated generation (the
/// chain's resume point after a restart on an empty active file).
fn prune_for_free_space(
    native: &std::path::Path,
    ocsf: &std::path::Path,
    min_free_bytes: u64,
    free: impl Fn(&std::path::Path) -> Option<u64>,
) -> Option<String> {
    if min_free_bytes == 0 {
        return None;
    }
    let dir = native
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let rotated = rotated_audit_files(native);
    let mut gone = Vec::new();
    for (g, _) in rotated.iter().take(rotated.len().saturating_sub(1)) {
        match free(dir) {
            Some(bytes) if bytes < min_free_bytes => {
                delete_generation(native, ocsf, *g);
                gone.push(*g);
            }
            _ => break,
        }
    }
    if gone.is_empty() {
        return None;
    }
    tracing::error!(
        generations = ?gone,
        min_free_bytes,
        "AUDIT: volume nearly full; deleted the oldest rotated audit files"
    );
    Some(format!(
        "free space below min_free_bytes={min_free_bytes}; deleted generations {gone:?}"
    ))
}

#[cfg(unix)]
fn free_space_bytes(dir: &std::path::Path) -> Option<u64> {
    let s = rustix::fs::statvfs(dir).ok()?;
    Some(s.f_bavail.saturating_mul(s.f_frsize))
}

#[cfg(not(unix))]
fn free_space_bytes(_dir: &std::path::Path) -> Option<u64> {
    None
}

/// Chain record for deleted rotated files, so the gap they leave is
/// explained inside the log itself.
fn audit_pruned_event(note: &str) -> AuditEvent {
    let mut event = audit_resume_event(note);
    event.kind = AuditKind::Maintenance;
    event.outcome = Outcome::Failure {
        error_type: Some("audit_pruned".into()),
        error_code: Some("PRUNED".into()),
        message: Some(note.to_string()),
    };
    event
}

/// `<active>.<generation>`: the active path plus a dot and a digits-only
/// suffix. The generation counts rotations, so it orders files without
/// trusting mtime. It is not a seq: a `BROKEN:` resume restarts seq at 0.
fn rotated_path(active: &std::path::Path, generation: u64) -> std::path::PathBuf {
    let mut name = active.as_os_str().to_os_string();
    name.push(format!(".{generation:08}"));
    std::path::PathBuf::from(name)
}

/// Rotated generations of `active`, oldest first. A reader of the whole log
/// (`--verify-audit`, query history) reads these, then `active`.
pub fn rotated_audit_files(active: &std::path::Path) -> Vec<(u64, std::path::PathBuf)> {
    let (Some(dir), Some(base)) = (active.parent(), active.file_name()) else {
        return Vec::new();
    };
    let dir = if dir.as_os_str().is_empty() {
        std::path::Path::new(".")
    } else {
        dir
    };
    let prefix = format!("{}.", base.to_string_lossy());
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out: Vec<(u64, std::path::PathBuf)> = entries
        .filter_map(Result::ok)
        .filter_map(|e| {
            let name = e.file_name().to_string_lossy().into_owned();
            let digits = name.strip_prefix(&prefix)?;
            // At least the padded width: logrotate's `audit.jsonl.1` numbers
            // newest-first and must not be read as an old generation.
            if digits.len() < 8 || !digits.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let generation: u64 = digits.parse().ok()?;
            Some((generation, dir.join(&name)))
        })
        .collect();
    out.sort_by_key(|(g, _)| *g);
    out
}

/// Rename `active` to `rotated` and open a fresh file at `active`. On a
/// failed open the rename is undone, so the caller's sink (still writing the
/// moved inode) and the path agree again and the next check retries.
fn rotate_one(
    active: &std::path::Path,
    rotated: &std::path::Path,
) -> Result<std::fs::File, String> {
    std::fs::rename(active, rotated).map_err(|e| {
        format!(
            "rename '{}' -> '{}': {e}",
            active.display(),
            rotated.display()
        )
    })?;
    open_sink_file(active).inspect_err(|_| {
        let _ = std::fs::rename(rotated, active);
    })
}

/// Default bound on the writer queue. Large enough for a burst of statements
/// but finite so a stalled disk cannot grow the process to OOM.
pub const fn default_audit_queue_capacity() -> usize {
    10_000
}

/// Error returned by [`AuditLogger::try_log`] / [`AuditLogger::try_log_event`]
/// when the queue is full or the writer thread has exited.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuditWriteError {
    QueueFull,
    WriterGone,
}

impl std::fmt::Display for AuditWriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AuditWriteError::QueueFull => write!(f, "audit writer queue is full"),
            AuditWriteError::WriterGone => write!(f, "audit writer thread is gone"),
        }
    }
}

impl std::error::Error for AuditWriteError {}

/// Message type sent to the audit writer thread.
enum AuditMsg {
    /// Legacy `AuditEntry` path from `log()`. Already PII-redacted.
    /// Written as flat `AuditEntry` JSON + an appended `integrity` block,
    /// preserving the on-disk format for consumers that parse the flat shape.
    Legacy(Box<AuditEntry>),
    /// Canonical event from `log_event()`. Fan-out to all sinks with chain stamp.
    Event(Box<AuditEvent>),
    Flush(std::sync::mpsc::Sender<()>),
}

pub struct AuditLogger {
    tx: Option<SyncSender<AuditMsg>>,
    worker: Mutex<Option<JoinHandle<()>>>,
    fail_mode: AuditFailMode,
    writable: Arc<AtomicBool>,
    dropped: Option<IntCounterVec>,
    /// Shared with the worker thread. `None` until `with_gdpr` is called;
    /// the worker reads a snapshot each time it processes events.
    gdpr: Arc<Mutex<Option<GdprConfig>>>,
    /// Optional additional OCSF spool sink added via `with_export_spool`.
    /// Shared with the worker; set once at startup before the logger is used.
    /// Written to for every canonical `Event` message, independent of `AuditFormat`.
    spool_sink: Arc<Mutex<Option<OcsfJsonlSink>>>,
    /// Fields left out of every record, applied before the entry is queued.
    privacy: AuditPrivacy,
}

/// Derive the OCSF file path from the native path.
///
/// Given `audit.jsonl`, produces `audit.ocsf.jsonl`.
/// Given `audit` (no extension), produces `audit.ocsf.jsonl`.
/// This keeps both files in the same directory with clear naming.
fn ocsf_path_from(native_path: &std::path::Path) -> std::path::PathBuf {
    let stem = native_path
        .file_stem()
        .unwrap_or_default()
        .to_string_lossy();
    let dir = native_path
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."));
    dir.join(format!("{stem}.ocsf.jsonl"))
}

fn open_sink_file(path: &std::path::Path) -> Result<std::fs::File, String> {
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|e| format!("Failed to open audit log file '{}': {e}", path.display()))
}

/// Lock the spool sink tolerating poison. The writer thread is the only
/// steady-state holder; if a sink panicked while a guard was live, the data
/// behind the mutex is still a valid `Option<OcsfJsonlSink>`, and refusing to
/// take it would stop every later audit write (#643). Recover the guard and
/// keep shipping.
fn spool_lock(
    sink: &Mutex<Option<OcsfJsonlSink>>,
) -> std::sync::MutexGuard<'_, Option<OcsfJsonlSink>> {
    sink.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Truncates the OCSF export spool when every byte of it has been shipped.
///
/// Without it the spool grows for the life of the process. Truncation holds
/// the spool lock the writer thread takes for every record, so no record can
/// land between "is it drained?" and `set_len(0)`. The writer's file is
/// `O_APPEND`, so its next record goes to offset 0. Shipping stays correct
/// across the reset because the shipper's cursor is an `integrity.seq`, not
/// a byte offset, and the chain resumes from the native audit file, never
/// from the spool.
#[derive(Clone)]
pub struct SpoolCompactor {
    sink: Arc<Mutex<Option<OcsfJsonlSink>>>,
    path: std::path::PathBuf,
}

impl SpoolCompactor {
    /// Empty the spool if its length is exactly `shipped_to`, the byte offset
    /// the shipper has acked up to. Returns `Ok(true)` when it truncated.
    pub fn compact_if_drained(&self, shipped_to: u64) -> std::io::Result<bool> {
        // Held for the check AND the truncate: the writer's BufWriter can spill
        // to the file inside write_line, which runs under this lock. Records
        // still in the BufWriter need no flush: they are not in the file, were
        // never shipped, and land at offset 0 after the truncate. A partial
        // line on disk makes len != shipped_to, so it is never cut.
        let guard = spool_lock(&self.sink);
        if guard.is_none() {
            return Ok(false);
        }
        let len = std::fs::metadata(&self.path)?.len();
        if len == 0 || len != shipped_to {
            return Ok(false);
        }
        std::fs::OpenOptions::new()
            .write(true)
            .open(&self.path)?
            .set_len(0)?;
        Ok(true)
    }

    /// Remove the first `keep_from` bytes of the spool, which must end on a
    /// line boundary, and keep everything after them. Returns `Ok(false)`
    /// when there is no spool sink or the spool shrank underneath.
    ///
    /// The bulk copy of the kept tail runs without the lock, so the writer
    /// thread is not stalled for it: a long stall fills the writer queue,
    /// and under `fail_mode = closed` that refuses queries. Under the lock
    /// only the bytes appended during the copy move, then the copy is renamed
    /// over the spool and the sink reopened on it.
    pub fn trim_head(&self, keep_from: u64) -> std::io::Result<bool> {
        use std::io::{Read as _, Seek as _};
        let len0 = std::fs::metadata(&self.path)?.len();
        if keep_from == 0 || keep_from > len0 {
            return Ok(false);
        }
        let mut tmp_name = self.path.clone().into_os_string();
        tmp_name.push(".trim");
        let tmp = std::path::PathBuf::from(tmp_name);
        let result = (|| {
            let mut src = std::fs::File::open(&self.path)?;
            src.seek(std::io::SeekFrom::Start(keep_from))?;
            let mut dst = std::fs::File::create(&tmp)?;
            std::io::copy(&mut (&mut src).take(len0 - keep_from), &mut dst)?;

            let mut guard = spool_lock(&self.sink);
            let Some(sink) = guard.as_mut() else {
                return Ok(false);
            };
            // Whole records only from here on: the writer never leaves a
            // partial line behind a flush.
            sink.flush()?;
            let len1 = std::fs::metadata(&self.path)?.len();
            if len1 < len0 {
                return Ok(false);
            }
            std::io::copy(&mut (&mut src).take(len1 - len0), &mut dst)?;
            std::fs::rename(&tmp, &self.path)?;
            let file = open_sink_file(&self.path).map_err(std::io::Error::other)?;
            *guard = Some(OcsfJsonlSink::from_writer(Box::new(
                std::io::BufWriter::new(file),
            )));
            Ok(true)
        })();
        if !matches!(result, Ok(true)) {
            let _ = std::fs::remove_file(&tmp);
        }
        result
    }
}

fn record_drop(dropped: &Option<IntCounterVec>, reason: &'static str) {
    if let Some(c) = dropped {
        c.with_label_values(&[reason]).inc();
    }
}

/// Read the last non-empty line of `path` by scanning a trailing window.
/// Returns `Ok(None)` for an empty file. A torn last line is returned as-is
/// and classified by [`parse_integrity_from_line`].
fn read_last_nonempty_line(path: &std::path::Path) -> Result<Option<String>, String> {
    let mut file = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.to_string()),
    };
    let len = file.metadata().map_err(|e| e.to_string())?.len();
    if len == 0 {
        return Ok(None);
    }
    let start = len.saturating_sub(64 * 1024);
    file.seek(SeekFrom::Start(start))
        .map_err(|e| e.to_string())?;
    let mut buf = String::new();
    file.read_to_string(&mut buf).map_err(|e| e.to_string())?;
    Ok(buf
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .map(str::to_string))
}

fn parse_integrity_from_line(line: &str) -> Result<(u64, String), String> {
    let value: serde_json::Value =
        serde_json::from_str(line).map_err(|e| format!("unparseable json: {e}"))?;
    let integrity = value
        .get("integrity")
        .ok_or_else(|| "missing integrity".to_string())?;
    let seq = integrity
        .get("seq")
        .and_then(|s| s.as_u64())
        .ok_or_else(|| "missing integrity.seq".to_string())?;
    let hash = integrity
        .get("hash")
        .and_then(|s| s.as_str())
        .ok_or_else(|| "missing integrity.hash".to_string())?;
    if hash.is_empty() {
        return Err("empty integrity.hash".into());
    }
    Ok((seq, hash.to_string()))
}

/// Seed the in-memory chain from the last durable record, if any.
///
/// `Ok((chain, None))` continues from a parseable tip.
/// `Ok((chain, Some(reason)))` starts a `BROKEN:` segment; the caller should
/// emit an `AuditResume` event before accepting new records.
///
/// An empty or missing active file means a rotation just happened (or the
/// log is new), so the tip is the newest rotated file's last record. A torn
/// active file never falls back: that is a crash and must read as one.
fn resume_chain_from_path(path: &std::path::Path) -> (HashChain, Option<String>) {
    let last = match read_last_nonempty_line(path) {
        Ok(None) => match rotated_audit_files(path).pop() {
            Some((_, newest)) => read_last_nonempty_line(&newest),
            None => Ok(None),
        },
        other => other,
    };
    match last {
        Ok(None) => (HashChain::new(), None),
        Ok(Some(line)) => match parse_integrity_from_line(&line) {
            Ok((seq, hash)) => (HashChain::resume(seq, hash), None),
            Err(reason) => (HashChain::resume_broken(&reason), Some(reason)),
        },
        Err(reason) => (HashChain::resume_broken(&reason), Some(reason)),
    }
}

fn audit_resume_event(reason: &str) -> AuditEvent {
    AuditEvent {
        time: chrono::Utc::now(),
        kind: AuditKind::AuditResume,
        actor: Actor {
            username: "sqe-audit-writer".into(),
            subject: None,
            email: None,
            roles: Vec::new(),
            groups: Vec::new(),
            app_name: None,
        },
        outcome: Outcome::Failure {
            error_type: Some("audit_resume".into()),
            error_code: Some("BROKEN".into()),
            message: Some(reason.to_string()),
        },
        resources: Vec::new(),
        policy: None,
        timing: None,
        stats: None,
        query: None,
        session_id: None,
        client_ip: None,
        trace_id: None,
        query_id: None,
        transaction: None,
        session: None,
        tag_change: None,
        integrity: Integrity::default(),
    }
}

impl AuditLogger {
    /// Create a logger writing native JSONL to `path`.
    ///
    /// An empty path disables logging (no-op logger).
    pub fn new(path: &str) -> Result<Self, String> {
        Self::with_config(path, AuditFormat::Native)
    }

    /// Create a logger with format, queue bound, fail mode and drop counter.
    pub fn with_options(
        path: &str,
        format: AuditFormat,
        options: AuditLoggerOptions,
    ) -> Result<Self, String> {
        Self::build(path, format, options)
    }

    /// Create a logger with a configurable output format.
    ///
    /// - `Native`: writes to `path`.
    /// - `Ocsf`: writes OCSF JSON to `path`.
    /// - `Both`: writes native JSON to `path` and OCSF JSON to the derived
    ///   path (see [`ocsf_path_from`]).
    ///
    /// The legacy `log(&AuditEntry)` path always writes flat `AuditEntry` JSON
    /// (with an appended `integrity` block) to the native/ocsf sink's underlying
    /// file. `log_event` fans out to all sinks via the `AuditSink` trait.
    ///
    /// An empty `path` disables logging regardless of format.
    pub fn with_config(path: &str, format: AuditFormat) -> Result<Self, String> {
        Self::build(path, format, AuditLoggerOptions::default())
    }

    fn build(path: &str, format: AuditFormat, options: AuditLoggerOptions) -> Result<Self, String> {
        let fail_mode = options.fail_mode;
        let dropped = options.dropped;
        let rotation = options.rotation;
        let privacy = options.privacy;
        let queue_capacity = options.queue_capacity.max(1);
        if path.is_empty() {
            return Ok(Self {
                tx: None,
                worker: Mutex::new(None),
                fail_mode,
                writable: Arc::new(AtomicBool::new(true)),
                dropped,
                gdpr: Arc::new(Mutex::new(None)),
                spool_sink: Arc::new(Mutex::new(None)),
                privacy,
            });
        }

        let native_path = std::path::Path::new(path);

        // Open exactly one handle per physical file. The legacy `log()` path
        // routes through `native_sink.write_raw_line()` so there is never a
        // second writer on the native file.
        //
        // Layout by format:
        //   Native: native_sink -> path (legacy flat + canonical native JSON)
        //   Ocsf:   native_sink -> path (legacy flat only), ocsf_sink -> path.ocsf.jsonl (canonical OCSF)
        //   Both:   native_sink -> path (legacy flat + canonical native JSON), ocsf_sink -> path.ocsf.jsonl (canonical OCSF)
        //
        // `native_events` controls whether canonical events are also written to
        // native_sink (true for Native/Both; false for Ocsf where path is legacy-only).
        let native_file = open_sink_file(native_path)?;
        let native_sink =
            NativeJsonlSink::from_writer(Box::new(std::io::BufWriter::new(native_file)));

        let (ocsf_sink, native_events): (Option<OcsfJsonlSink>, bool) = match format {
            AuditFormat::Native => (None, true),
            AuditFormat::Ocsf => {
                // Canonical events go to the derived .ocsf.jsonl file only;
                // `path` carries legacy flat entries exclusively.
                let ocsf_p = ocsf_path_from(native_path);
                let ocsf_file = open_sink_file(&ocsf_p)?;
                (Some(OcsfJsonlSink::from_writer(Box::new(ocsf_file))), false)
            }
            AuditFormat::Both => {
                let ocsf_p = ocsf_path_from(native_path);
                let ocsf_file = open_sink_file(&ocsf_p)?;
                (Some(OcsfJsonlSink::from_writer(Box::new(ocsf_file))), true)
            }
        };

        let path_owned = path.to_string();
        let gdpr: Arc<Mutex<Option<GdprConfig>>> = Arc::new(Mutex::new(None));
        let gdpr_worker = Arc::clone(&gdpr);
        let spool_sink: Arc<Mutex<Option<OcsfJsonlSink>>> = Arc::new(Mutex::new(None));
        let spool_sink_worker = Arc::clone(&spool_sink);
        let dropped_worker = dropped.clone();
        let writable = Arc::new(AtomicBool::new(true));
        let writable_worker = Arc::clone(&writable);
        let resume_path = native_path.to_path_buf();
        let ocsf_path = ocsf_path_from(native_path);
        let (tx, rx) = mpsc::sync_channel::<AuditMsg>(queue_capacity);
        let worker = std::thread::Builder::new()
            .name("sqe-audit-writer".to_string())
            .spawn(move || {
                let mut native_sink = native_sink;
                let mut ocsf_sink = ocsf_sink;
                let (mut chain, resume_break) = resume_chain_from_path(&resume_path);
                if let Some(reason) = resume_break {
                    tracing::error!(
                        path = %resume_path.display(),
                        reason = %reason,
                        "AUDIT: unparseable tail; starting BROKEN chain segment"
                    );
                    Self::write_event(
                        &mut native_sink,
                        native_events,
                        &mut ocsf_sink,
                        &mut spool_lock(&spool_sink_worker),
                        &mut chain,
                        audit_resume_event(&reason),
                        None,
                        &path_owned,
                        &dropped_worker,
                    );
                }
                let mut last_space_check = std::time::Instant::now()
                    .checked_sub(SPACE_CHECK_EVERY)
                    .unwrap_or_else(std::time::Instant::now);
                while let Ok(msg) = rx.recv() {
                    writable_worker.store(true, Ordering::Relaxed);
                    // Snapshot GDPR config once per recv iteration. Config is
                    // written once at startup (with_gdpr); this lock is never
                    // contended on the hot path.
                    let gdpr_snap: Option<GdprSnap> = {
                        if let Ok(guard) = gdpr_worker.lock() {
                            guard.as_ref().map(|c| {
                                (
                                    c.tags.clone(),
                                    c.mode,
                                    c.salt.clone(),
                                    Arc::clone(&c.lookup),
                                )
                            })
                        } else {
                            None
                        }
                    };
                    // Flush acks wait until rotation below has run: a caller
                    // that logs again after `flush()` returns must land in
                    // the next file, not be drained into this one.
                    let mut acks: Vec<std::sync::mpsc::Sender<()>> = Vec::new();
                    match msg {
                        AuditMsg::Legacy(entry) => {
                            let mut batch = vec![*entry];
                            while let Ok(more) = rx.try_recv() {
                                match more {
                                    AuditMsg::Legacy(e) => batch.push(*e),
                                    AuditMsg::Event(e) => {
                                        // Write and clear the pending legacy batch first so
                                        // that the interleaved event gets a higher seq than
                                        // all legacy entries that arrived before it.
                                        Self::write_legacy_batch(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &mut chain,
                                            &batch,
                                            &path_owned,
                                            &dropped_worker,
                                        );
                                        batch.clear();
                                        Self::flush_sinks(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &path_owned,
                                        );
                                        // Now stamp and write the canonical event.
                                        Self::write_event(
                                            &mut native_sink,
                                            native_events,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &mut chain,
                                            *e,
                                            gdpr_snap.as_ref(),
                                            &path_owned,
                                            &dropped_worker,
                                        );
                                        Self::flush_sinks(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &path_owned,
                                        );
                                    }
                                    AuditMsg::Flush(ack) => {
                                        Self::write_legacy_batch(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &mut chain,
                                            &batch,
                                            &path_owned,
                                            &dropped_worker,
                                        );
                                        batch.clear();
                                        Self::flush_sinks(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &path_owned,
                                        );
                                        acks.push(ack);
                                        break;
                                    }
                                }
                            }
                            if !batch.is_empty() {
                                Self::write_legacy_batch(
                                    &mut native_sink,
                                    &mut ocsf_sink,
                                    &mut spool_lock(&spool_sink_worker),
                                    &mut chain,
                                    &batch,
                                    &path_owned,
                                    &dropped_worker,
                                );
                                Self::flush_sinks(
                                    &mut native_sink,
                                    &mut ocsf_sink,
                                    &mut spool_lock(&spool_sink_worker),
                                    &path_owned,
                                );
                            }
                        }
                        AuditMsg::Event(event) => {
                            let mut batch = vec![*event];
                            while let Ok(more) = rx.try_recv() {
                                match more {
                                    AuditMsg::Event(e) => batch.push(*e),
                                    AuditMsg::Legacy(e) => {
                                        Self::write_events(
                                            &mut native_sink,
                                            native_events,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &mut chain,
                                            &mut batch,
                                            gdpr_snap.as_ref(),
                                            &path_owned,
                                            &dropped_worker,
                                        );
                                        batch.clear();
                                        Self::flush_sinks(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &path_owned,
                                        );
                                        // Process this legacy entry immediately.
                                        Self::write_legacy_batch(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &mut chain,
                                            &[*e],
                                            &path_owned,
                                            &dropped_worker,
                                        );
                                        Self::flush_sinks(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &path_owned,
                                        );
                                    }
                                    AuditMsg::Flush(ack) => {
                                        Self::write_events(
                                            &mut native_sink,
                                            native_events,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &mut chain,
                                            &mut batch,
                                            gdpr_snap.as_ref(),
                                            &path_owned,
                                            &dropped_worker,
                                        );
                                        batch.clear();
                                        Self::flush_sinks(
                                            &mut native_sink,
                                            &mut ocsf_sink,
                                            &mut spool_lock(&spool_sink_worker),
                                            &path_owned,
                                        );
                                        acks.push(ack);
                                        break;
                                    }
                                }
                            }
                            if !batch.is_empty() {
                                Self::write_events(
                                    &mut native_sink,
                                    native_events,
                                    &mut ocsf_sink,
                                    &mut spool_lock(&spool_sink_worker),
                                    &mut chain,
                                    &mut batch,
                                    gdpr_snap.as_ref(),
                                    &path_owned,
                                    &dropped_worker,
                                );
                                Self::flush_sinks(
                                    &mut native_sink,
                                    &mut ocsf_sink,
                                    &mut spool_lock(&spool_sink_worker),
                                    &path_owned,
                                );
                            }
                        }
                        AuditMsg::Flush(ack) => {
                            Self::flush_sinks(
                                &mut native_sink,
                                &mut ocsf_sink,
                                &mut spool_lock(&spool_sink_worker),
                                &path_owned,
                            );
                            acks.push(ack);
                        }
                    }
                    // Every arm above ends flushed, so a rename here never
                    // strands buffered bytes in the old file.
                    let mut notes: Vec<String> = Self::maybe_rotate(
                        &mut native_sink,
                        &mut ocsf_sink,
                        &resume_path,
                        &ocsf_path,
                        rotation,
                    )
                    .into_iter()
                    .collect();
                    // Space can run out between rotations (other writers on
                    // the volume), so the floor is checked on its own clock.
                    if rotation.min_free_bytes > 0
                        && last_space_check.elapsed() >= SPACE_CHECK_EVERY
                    {
                        last_space_check = std::time::Instant::now();
                        notes.extend(prune_for_free_space(
                            &resume_path,
                            &ocsf_path,
                            rotation.min_free_bytes,
                            free_space_bytes,
                        ));
                    }
                    if !notes.is_empty() {
                        let note = notes.join("; ");
                        Self::write_event(
                            &mut native_sink,
                            native_events,
                            &mut ocsf_sink,
                            &mut spool_lock(&spool_sink_worker),
                            &mut chain,
                            audit_pruned_event(&note),
                            None,
                            &path_owned,
                            &dropped_worker,
                        );
                        Self::flush_sinks(
                            &mut native_sink,
                            &mut ocsf_sink,
                            &mut spool_lock(&spool_sink_worker),
                            &path_owned,
                        );
                    }
                    for ack in acks {
                        let _ = ack.send(());
                    }
                }
                Self::flush_sinks(
                    &mut native_sink,
                    &mut ocsf_sink,
                    &mut spool_lock(&spool_sink_worker),
                    &path_owned,
                );
            })
            .map_err(|e| format!("Failed to start audit writer thread: {e}"))?;

        info!(path = path, "Audit log initialized");
        Ok(Self {
            tx: Some(tx),
            worker: Mutex::new(Some(worker)),
            fail_mode,
            writable,
            dropped,
            gdpr,
            spool_sink,
            privacy,
        })
    }

    /// Write a batch of legacy `AuditEntry` records as flat JSON + integrity block.
    ///
    /// Routes through `native_sink.write_raw_line` so there is exactly one writer
    /// on the native file (Defect 2 fix).
    ///
    /// Each entry also goes to the OCSF sink and the export spool when they
    /// are active, as the SAME chained record: the converted event carries
    /// the native line's `integrity`, so `metadata.uid` is its hash. The text
    /// is the entry's own, already redacted by `try_log` before queueing;
    /// nothing is re-derived from the raw SQL. Before this, secret-bearing
    /// statements (CREATE/DROP/SHOW SECRET, ATTACH, DETACH) reached
    /// `audit.jsonl` only and an OCSF-only SIEM never saw them.
    fn write_legacy_batch(
        native_sink: &mut NativeJsonlSink,
        ocsf_sink: &mut Option<OcsfJsonlSink>,
        spool_sink: &mut Option<OcsfJsonlSink>,
        chain: &mut HashChain,
        batch: &[AuditEntry],
        path: &str,
        dropped: &Option<IntCounterVec>,
    ) {
        for entry in batch {
            let body_json = match serde_json::to_string(entry) {
                Ok(j) => j,
                Err(e) => {
                    tracing::error!("AUDIT: serialization failed: {e}");
                    record_drop(dropped, "io");
                    continue;
                }
            };
            // Build integrity: seq + prev_hash are set by the chain state;
            // hash = sha256(prev_hash || body_json).
            let seq = chain.next_seq();
            let prev = chain.current_prev_hash().to_string();
            let hash = chain_hash_raw(&prev, body_json.as_bytes());
            chain.advance(hash.clone());
            let integrity = Integrity {
                seq,
                prev_hash: prev,
                hash,
            };
            let line = inject_integrity(&body_json, &integrity);
            if let Err(e) = native_sink.write_raw_line(&line) {
                tracing::error!("AUDIT: write failed for '{path}': {e}");
                record_drop(dropped, "io");
            }
            if ocsf_sink.is_none() && spool_sink.is_none() {
                continue;
            }
            let mut event = AuditEvent::from(entry.clone());
            event.integrity = integrity;
            if let Some(sink) = ocsf_sink.as_mut() {
                if let Err(e) = sink.write_line(&event) {
                    tracing::error!("AUDIT: write failed for '{path}': {e}");
                    record_drop(dropped, "io");
                }
            }
            if let Some(sink) = spool_sink.as_mut() {
                if let Err(e) = sink.write_line(&event) {
                    tracing::error!("AUDIT: spool write failed for '{path}': {e}");
                    record_drop(dropped, "io");
                }
            }
        }
    }

    /// Apply GDPR masking + PII redaction to an event's query text.
    ///
    /// Called on the writer thread BEFORE chain stamping so the chain covers the
    /// redacted bytes. Masking order:
    ///
    /// 1. For each `Resource`, call `lookup.column_tags(...)`.
    ///    - `Some(map)`: collect columns whose tag set intersects `gdpr_tags`.
    ///    - `None`: set a `fallback` flag (unknown tag state, must fail closed).
    /// 2. If any masked columns found, run `mask_gdpr_columns`.
    /// 3. Always run `redact_pii` (belt-and-suspenders for known PII patterns).
    /// 4. If `fallback` is set (ANY resource had unknown tag state), run
    ///    `strip_sql_literals` unconditionally. This is the fail-closed contract:
    ///    a free-form literal from the unknown resource must not survive even when
    ///    other resources returned known GDPR columns. `strip_sql_literals` is
    ///    idempotent; running it after `mask_gdpr_columns` is safe.
    fn apply_gdpr_masking(event: &mut AuditEvent, gdpr: &GdprSnap) {
        let (tags, mode, salt, lookup) = gdpr;
        let Some(ref mut query) = event.query else {
            return;
        };
        let Some(ref text) = query.text.clone() else {
            return;
        };

        let mut masked_cols: Vec<String> = Vec::new();
        let mut fallback = false;

        for resource in &event.resources {
            match lookup.column_tags(
                resource.catalog.as_deref(),
                &resource.namespace,
                &resource.name,
            ) {
                Some(col_map) => {
                    for (col, col_tags) in &col_map {
                        if col_tags
                            .iter()
                            .any(|t| tags.iter().any(|g| g.eq_ignore_ascii_case(t)))
                            && !masked_cols.contains(col)
                        {
                            masked_cols.push(col.clone());
                        }
                    }
                }
                None => {
                    fallback = true;
                }
            }
        }

        let mut out = text.clone();

        if !masked_cols.is_empty() {
            out = mask_gdpr_columns(&out, &masked_cols, *mode, salt);
        }

        // Always apply PII pattern redaction.
        out = redact_pii(&out);

        // If any resource had unknown tag state, strip all literals as the
        // conservative fail-closed path. This runs regardless of whether known
        // GDPR columns were also masked: a free-form literal belonging to the
        // unknown resource must not survive in either case.
        if fallback {
            out = strip_sql_literals(&out);
        }

        query.text = Some(out);
    }

    /// Apply `redact_pii` to `event.query.text` when no GDPR masking is active.
    ///
    /// When GDPR masking IS active, `apply_gdpr_masking` runs `redact_pii`
    /// internally (step 3 of its masking order). This method covers the
    /// complementary case so that `redact_pii` runs unconditionally on every
    /// `log_event` path, matching the redaction contract of the legacy `log()` path.
    fn redact_event_query(event: &mut AuditEvent) {
        if let Some(ref mut query) = event.query {
            if let Some(ref text) = query.text.clone() {
                query.text = Some(redact_pii(text));
            }
        }
    }

    /// Write a single canonical `AuditEvent` to active sinks with chain stamping.
    ///
    /// `native_events` controls whether the event is also written to `native_sink`
    /// (native JSON format). When false (Ocsf-only mode), only the OCSF sink
    /// receives canonical events; `native_sink` still handles legacy flat entries.
    ///
    /// Redaction order (applied before chain stamping so the chain covers redacted bytes):
    /// - When `gdpr` is `Some`: GDPR-tag masking runs via `apply_gdpr_masking`,
    ///   which internally calls `redact_pii` as its step 3.
    /// - When `gdpr` is `None`: `redact_pii` runs unconditionally via
    ///   `redact_event_query`, matching the legacy `log()` redaction contract.
    #[allow(clippy::too_many_arguments)]
    fn write_event(
        native_sink: &mut NativeJsonlSink,
        native_events: bool,
        ocsf_sink: &mut Option<OcsfJsonlSink>,
        spool_sink: &mut Option<OcsfJsonlSink>,
        chain: &mut HashChain,
        mut event: AuditEvent,
        gdpr: Option<&GdprSnap>,
        path: &str,
        dropped: &Option<IntCounterVec>,
    ) {
        if let Some(g) = gdpr {
            Self::apply_gdpr_masking(&mut event, g);
        } else {
            Self::redact_event_query(&mut event);
        }
        chain.stamp(&mut event);
        if native_events {
            if let Err(e) = native_sink.write_line(&event) {
                tracing::error!("AUDIT: write failed for '{path}': {e}");
                record_drop(dropped, "io");
            }
        }
        if let Some(sink) = ocsf_sink.as_mut() {
            if let Err(e) = sink.write_line(&event) {
                tracing::error!("AUDIT: write failed for '{path}': {e}");
                record_drop(dropped, "io");
            }
        }
        // Export spool: written after chain.stamp so metadata.sequence is present.
        // Active regardless of AuditFormat.
        if let Some(sink) = spool_sink.as_mut() {
            if let Err(e) = sink.write_line(&event) {
                tracing::error!("AUDIT: spool write failed for '{path}': {e}");
                record_drop(dropped, "io");
            }
        }
    }

    /// Write a batch of canonical `AuditEvent` records to active sinks with chain stamping.
    ///
    /// See `write_event` for the `native_events` and `gdpr` semantics.
    #[allow(clippy::too_many_arguments)]
    fn write_events(
        native_sink: &mut NativeJsonlSink,
        native_events: bool,
        ocsf_sink: &mut Option<OcsfJsonlSink>,
        spool_sink: &mut Option<OcsfJsonlSink>,
        chain: &mut HashChain,
        batch: &mut [AuditEvent],
        gdpr: Option<&GdprSnap>,
        path: &str,
        dropped: &Option<IntCounterVec>,
    ) {
        for event in batch.iter_mut() {
            if let Some(g) = gdpr {
                Self::apply_gdpr_masking(event, g);
            } else {
                Self::redact_event_query(event);
            }
            chain.stamp(event);
            if native_events {
                if let Err(e) = native_sink.write_line(event) {
                    tracing::error!("AUDIT: write failed for '{path}': {e}");
                    record_drop(dropped, "io");
                }
            }
            if let Some(sink) = ocsf_sink.as_mut() {
                if let Err(e) = sink.write_line(event) {
                    tracing::error!("AUDIT: write failed for '{path}': {e}");
                    record_drop(dropped, "io");
                }
            }
            // Export spool: written after chain.stamp so metadata.sequence is present.
            // Active regardless of AuditFormat.
            if let Some(sink) = spool_sink.as_mut() {
                if let Err(e) = sink.write_line(event) {
                    tracing::error!("AUDIT: spool write failed for '{path}': {e}");
                    record_drop(dropped, "io");
                }
            }
        }
    }

    fn flush_sinks(
        native_sink: &mut NativeJsonlSink,
        ocsf_sink: &mut Option<OcsfJsonlSink>,
        spool_sink: &mut Option<OcsfJsonlSink>,
        path: &str,
    ) {
        if let Err(e) = native_sink.flush() {
            tracing::error!("AUDIT: flush failed for '{path}': {e}");
        }
        if let Some(sink) = ocsf_sink.as_mut() {
            if let Err(e) = sink.flush() {
                tracing::error!("AUDIT: flush failed for '{path}': {e}");
            }
        }
        if let Some(sink) = spool_sink.as_mut() {
            if let Err(e) = sink.flush() {
                tracing::error!("AUDIT: spool flush failed for '{path}': {e}");
            }
        }
    }

    /// Rotate the native file (and the OCSF file, when one is written) once
    /// either reaches `max_file_bytes`. Both move to the same generation so
    /// they pair up. The in-memory chain is untouched: the first record of
    /// the new file chains to the last record of the rotated one, and a
    /// restart on the still-empty new file resumes from the rotated file.
    ///
    /// Returns a note when rotated files were deleted, for the caller to
    /// write into the chain: a verifier then sees why the history starts
    /// late, instead of a silent gap.
    fn maybe_rotate(
        native_sink: &mut NativeJsonlSink,
        ocsf_sink: &mut Option<OcsfJsonlSink>,
        native_path: &std::path::Path,
        ocsf_path: &std::path::Path,
        rotation: AuditRotation,
    ) -> Option<String> {
        let max = rotation.max_file_bytes;
        if max == 0 {
            return None;
        }
        let len = |p: &std::path::Path| std::fs::metadata(p).map_or(0, |m| m.len());
        if len(native_path) < max && (ocsf_sink.is_none() || len(ocsf_path) < max) {
            return None;
        }
        let rotated = rotated_audit_files(native_path);
        let generation = rotated.last().map_or(1, |(g, _)| g + 1);
        match rotate_one(native_path, &rotated_path(native_path, generation)) {
            Ok(file) => {
                *native_sink =
                    NativeJsonlSink::from_writer(Box::new(std::io::BufWriter::new(file)));
            }
            Err(e) => {
                tracing::error!(err = %e, "AUDIT: rotation failed; still writing the current file");
                return None;
            }
        }
        if ocsf_sink.is_some() {
            match rotate_one(ocsf_path, &rotated_path(ocsf_path, generation)) {
                Ok(file) => *ocsf_sink = Some(OcsfJsonlSink::from_writer(Box::new(file))),
                Err(e) => {
                    tracing::error!(err = %e, "AUDIT: OCSF rotation failed; still writing the current file");
                }
            }
        }
        info!(
            path = %native_path.display(),
            generation,
            "Audit log rotated"
        );
        let mut notes = Vec::new();
        if rotation.max_files > 0 {
            let total = rotated.len() + 1;
            let excess = total.saturating_sub(rotation.max_files);
            let gone: Vec<u64> = rotated.iter().take(excess).map(|(g, _)| *g).collect();
            for g in &gone {
                delete_generation(native_path, ocsf_path, *g);
            }
            if !gone.is_empty() {
                notes.push(format!(
                    "max_files={} deleted generations {gone:?}",
                    rotation.max_files
                ));
            }
        }
        (!notes.is_empty()).then(|| notes.join("; "))
    }

    /// Configure GDPR-tag masking on the audit writer.
    ///
    /// Must be called after `with_config` and before the logger is shared.
    /// When `tags` is empty, this call is a no-op (masking stays disabled).
    ///
    /// The `lookup` backend is called on the worker thread for each event that
    /// carries resources. The coordinator wires `AuditTagAdapter` (wrapping
    /// `CacheTagSource`) so tag resolution uses the existing metadata cache with
    /// zero extra network calls.
    ///
    /// `salt` should be stable within a deployment (set once at startup, derived
    /// from a random UUID or a config field). It enables correlation of the same
    /// column token across log lines but is NOT secret-grade.
    pub fn with_gdpr(
        self,
        tags: Vec<String>,
        mode: GdprIdentifierMode,
        salt: String,
        lookup: Arc<dyn TagLookup>,
    ) -> Self {
        if !tags.is_empty() {
            if let Ok(mut guard) = self.gdpr.lock() {
                *guard = Some(GdprConfig {
                    tags,
                    mode,
                    salt,
                    lookup,
                });
            }
        }
        self
    }

    /// Attach an additional OCSF JSONL spool file.
    ///
    /// Every canonical event written via `log_event` is also written to `spool_path`
    /// in OCSF format, regardless of the `AuditFormat` passed to `with_config`. The
    /// spool file is the source consumed by `OtlpLogShipper` for SIEM export.
    ///
    /// Must be called before the logger is shared or any events are logged.
    /// The spool file is opened in append mode; it is created if it does not exist.
    /// Errors opening the file are returned and the logger is not modified.
    /// A handle that empties the export spool once the shipper has shipped all
    /// of it. Hand it to `OtlpLogShipper::with_compactor`.
    pub fn spool_compactor(&self, spool_path: &str) -> SpoolCompactor {
        SpoolCompactor {
            sink: Arc::clone(&self.spool_sink),
            path: std::path::PathBuf::from(spool_path),
        }
    }

    pub fn with_export_spool(self, spool_path: &str) -> Result<Self, String> {
        let file = open_sink_file(std::path::Path::new(spool_path))?;
        // BufWriter ensures that flush_sinks -> sink.flush() is the mechanism that
        // makes records durable. Without BufWriter, writes bypass the user-space
        // buffer and the flush call becomes a no-op, which means the test would pass
        // even if flush_sinks never flushed the spool.
        let sink = OcsfJsonlSink::from_writer(Box::new(std::io::BufWriter::new(file)));
        if let Ok(mut guard) = self.spool_sink.lock() {
            *guard = Some(sink);
        }
        Ok(self)
    }

    /// True when new statements may run under `fail_mode = closed`.
    ///
    /// Open mode always returns true (drops are counted, not fatal). A disabled
    /// logger (empty path) is writable. Closed mode returns false after a full
    /// queue or a dead writer until the process is restarted.
    pub fn is_writable(&self) -> bool {
        match self.fail_mode {
            AuditFailMode::Open => true,
            AuditFailMode::Closed => self.tx.is_none() || self.writable.load(Ordering::Relaxed),
        }
    }

    pub fn fail_mode(&self) -> AuditFailMode {
        self.fail_mode
    }

    pub fn log(&self, entry: &AuditEntry) {
        let _ = self.try_log(entry);
    }

    pub fn try_log(&self, entry: &AuditEntry) -> Result<(), AuditWriteError> {
        let Some(ref tx) = self.tx else {
            return Ok(());
        };

        // Redaction runs on the caller side, before the entry is queued.
        // For `log_event`, the worker thread applies `redact_pii` (and GDPR
        // masking when configured) before writing to any sink.
        let mut redacted = entry.clone();
        if self.privacy.omit_query_text {
            redacted.query_text_len = entry.query_text.as_ref().map(String::len);
            redacted.query_text = None;
        } else {
            redacted.query_text = entry.query_text.as_deref().map(redact_pii);
        }

        self.enqueue(tx, AuditMsg::Legacy(Box::new(redacted)))
    }

    /// Log a canonical `AuditEvent` directly. The worker thread applies
    /// `redact_pii` unconditionally and GDPR masking when configured before
    /// writing to any sink. Callers do not need to pre-sanitise the event.
    pub fn log_event(&self, event: AuditEvent) {
        let _ = self.try_log_event(event);
    }

    pub fn try_log_event(&self, event: AuditEvent) -> Result<(), AuditWriteError> {
        let Some(ref tx) = self.tx else {
            return Ok(());
        };
        let mut event = event;
        self.privacy.apply(&mut event);
        self.enqueue(tx, AuditMsg::Event(Box::new(event)))
    }

    fn enqueue(&self, tx: &SyncSender<AuditMsg>, msg: AuditMsg) -> Result<(), AuditWriteError> {
        match tx.try_send(msg) {
            Ok(()) => {
                self.writable.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Full(_)) => {
                record_drop(&self.dropped, "queue_full");
                self.writable.store(false, Ordering::Relaxed);
                tracing::error!("AUDIT: writer queue full, event not recorded");
                Err(AuditWriteError::QueueFull)
            }
            Err(TrySendError::Disconnected(_)) => {
                record_drop(&self.dropped, "writer_gone");
                self.writable.store(false, Ordering::Relaxed);
                tracing::error!("AUDIT: writer dropped, event not recorded");
                Err(AuditWriteError::WriterGone)
            }
        }
    }

    /// Block until every entry sent before this call has been flushed to disk.
    /// Intended for shutdown paths and tests that read the file synchronously.
    pub fn flush(&self) {
        let Some(ref tx) = self.tx else {
            return;
        };
        let (ack_tx, ack_rx) = mpsc::channel();
        if tx.send(AuditMsg::Flush(ack_tx)).is_err() {
            self.writable.store(false, Ordering::Relaxed);
            return;
        }
        let _ = ack_rx.recv();
    }
}

impl Drop for AuditLogger {
    fn drop(&mut self) {
        self.flush();
        // Drop the sender so the writer thread exits, then join.
        self.tx.take();
        if let Ok(mut guard) = self.worker.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
    }
}

impl std::fmt::Debug for AuditLogger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuditLogger")
            .field("active", &self.tx.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use tempfile::TempDir;

    fn fresh_audit_path(name: &str) -> (TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().expect("create tempdir");
        let path = dir.path().join(name);
        (dir, path)
    }

    fn test_entry() -> AuditEntry {
        AuditEntry {
            timestamp: Utc::now().to_rfc3339(),
            username: "test".to_string(),
            session_id: Some("sess-123".to_string()),
            query_hash: query_hash("SELECT 1"),
            query_text: Some("SELECT 1".to_string()),
            query_text_len: None,
            statement_type: "query".to_string(),
            duration_ms: 42,
            rows_returned: 1,
            status: "success".to_string(),
            client_ip: Some("127.0.0.1".to_string()),
            tables_touched: Vec::new(),
            row_filters_applied: 0,
            columns_masked: Vec::new(),
            columns_restricted: Vec::new(),
            policy_denied: false,
        }
    }

    #[test]
    fn test_noop_logger() {
        let logger = AuditLogger::new("").unwrap();
        logger.log(&test_entry());
    }

    #[test]
    fn audit_entry_serialization_table() {
        let mut omits_none = test_entry();
        omits_none.query_text = None;
        omits_none.client_ip = None;
        omits_none.session_id = None;
        let mut policy_fields = test_entry();
        policy_fields.row_filters_applied = 2;
        policy_fields.columns_masked = vec!["salary".to_string(), "ssn".to_string()];
        policy_fields.columns_restricted = vec!["notes".to_string()];
        policy_fields.policy_denied = false;
        let mut policy_denied = test_entry();
        policy_denied.policy_denied = true;

        // (label, entry, substrings the JSON must hold, substrings it must not)
        let cases: Vec<(&str, AuditEntry, Vec<&str>, Vec<&str>)> = vec![
            (
                "test_audit_entry_serialization",
                test_entry(),
                vec![
                    "\"username\":\"test\"",
                    "\"query_hash\":",
                    "\"session_id\":\"sess-123\"",
                ],
                vec![],
            ),
            (
                "test_audit_entry_omits_none_fields",
                omits_none,
                vec![],
                vec!["query_text", "client_ip", "session_id"],
            ),
            (
                "test_audit_entry_policy_fields_serialize",
                policy_fields,
                vec![
                    "\"row_filters_applied\":2",
                    "\"columns_masked\":[\"salary\",\"ssn\"]",
                    "\"columns_restricted\":[\"notes\"]",
                    "\"policy_denied\":false",
                ],
                vec![],
            ),
            (
                "test_audit_entry_policy_denied_serialize",
                policy_denied,
                vec!["\"policy_denied\":true"],
                vec![],
            ),
        ];
        let mut failures = Vec::new();
        for (label, entry, present, absent) in cases {
            let json = serde_json::to_string(&entry).unwrap();
            for needle in present {
                if !json.contains(needle) {
                    failures.push(format!("{label}: {needle:?} missing from {json}"));
                }
            }
            for needle in absent {
                if json.contains(needle) {
                    failures.push(format!("{label}: {needle:?} must not appear in {json}"));
                }
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn test_audit_entry_deserializes_legacy_without_policy_fields() {
        // A pre-existing log line (no policy fields) must still parse, defaulting
        // the new fields. Guards the `serde(default)` contract for log consumers.
        let legacy = r#"{
            "timestamp": "2026-01-01T00:00:00Z",
            "username": "bob",
            "query_hash": "abc",
            "statement_type": "query",
            "duration_ms": 1,
            "rows_returned": 0,
            "status": "success"
        }"#;
        let entry: AuditEntry = serde_json::from_str(legacy).unwrap();
        assert_eq!(entry.row_filters_applied, 0);
        assert!(entry.columns_masked.is_empty());
        assert!(entry.columns_restricted.is_empty());
        assert!(!entry.policy_denied);
    }

    #[test]
    fn query_hash_table() {
        // (label, sql a, sql b, want equal hashes)
        let cases = [
            // Hashes should match after normalisation.
            (
                "test_query_hash_normalises",
                "select  1  from   t",
                "SELECT 1 FROM T",
                true,
            ),
            (
                "test_query_hash_differs_for_different_sql",
                "SELECT 1",
                "SELECT 2",
                false,
            ),
        ];
        let mut failures = Vec::new();
        for (label, a, b, want_equal) in cases {
            let (h1, h2) = (query_hash(a), query_hash(b));
            if (h1 == h2) != want_equal {
                failures.push(format!("{label}: {h1} vs {h2}, want equal = {want_equal}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// #812: one query shape, one fingerprint, whatever its values.
    #[test]
    fn test_query_fingerprint_ignores_literals() {
        let a = query_fingerprint("SELECT * FROM t WHERE id = 1 AND name = 'bob'");
        let b = query_fingerprint("select *  from t where id = 22 and name = 'it''s'");
        assert_eq!(a, b);
        assert_ne!(a, query_fingerprint("SELECT * FROM t WHERE id2 = 1"));
        assert_ne!(
            a,
            query_hash("SELECT * FROM t WHERE id = 1 AND name = 'bob'")
        );
    }

    #[test]
    fn file_logger_flush_table() {
        // (label, number of entries logged before the flush)
        let cases = [
            ("test_file_logger_writes", 1usize),
            // All entries are visible after flush.
            ("test_flush_blocks_until_written", 50),
        ];
        let mut failures = Vec::new();
        for (label, n) in cases {
            let (_dir, path) = fresh_audit_path("sqe-audit-test.jsonl");
            let logger = AuditLogger::new(path.to_str().unwrap()).unwrap();
            for _ in 0..n {
                logger.log(&test_entry());
            }
            logger.flush();

            let content = std::fs::read_to_string(&path).unwrap();
            let lines: Vec<&str> = content.lines().collect();
            if lines.len() != n {
                failures.push(format!(
                    "{label}: got {} entries, want {n}: {content}",
                    lines.len()
                ));
            }
            if n == 1
                && !(lines[0].contains("\"username\":\"test\"") && lines[0].contains("query_hash"))
            {
                failures.push(format!(
                    "{label}: entry lacks username/query_hash: {content}"
                ));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    #[test]
    fn written_log_redaction_table() {
        // (label, statement type, query text, secret that must not reach the
        // file, marker that must)
        let cases = [
            (
                "test_audit_log_does_not_contain_create_secret_literal",
                "create_secret",
                "CREATE SECRET prod_token (TYPE bearer, TOKEN 'eyJSECRETJWTPAYLOAD')",
                "eyJSECRETJWTPAYLOAD",
                "[REDACTED]",
            ),
            (
                "test_log_redacts_pii_in_written_file",
                "query",
                "SELECT * FROM users WHERE email = 'carol@example.com'",
                "carol@example.com",
                "[EMAIL]",
            ),
        ];
        let mut failures = Vec::new();
        for (label, statement_type, text, leaked, marker) in cases {
            let (_dir, path) = fresh_audit_path("sqe-audit-redact-test.jsonl");
            let logger = AuditLogger::new(path.to_str().unwrap()).unwrap();
            let mut entry = test_entry();
            entry.statement_type = statement_type.to_string();
            entry.query_text = Some(text.to_string());
            logger.log(&entry);
            logger.flush();

            let content = std::fs::read_to_string(&path).unwrap();
            // Exactly one entry must exist so the negative assertion below is
            // meaningful.
            if content.lines().count() != 1 {
                failures.push(format!("{label}: want exactly one entry, got: {content}"));
            }
            if content.contains(leaked) {
                failures.push(format!(
                    "{label}: {leaked:?} leaked to audit log: {content}"
                ));
            }
            if !content.contains(marker) {
                failures.push(format!("{label}: {marker:?} missing from {content}"));
            }
        }
        assert!(failures.is_empty(), "{failures:#?}");
    }

    /// Regression test for two defects fixed in this commit:
    ///
    /// Defect 1 (ordering): interleaved log()/log_event() must preserve arrival order in
    /// the file (seq strictly increasing, event at position 2 not position 0).
    ///
    /// Defect 2 (torn lines): every line in the native file must parse as valid JSON
    /// (single-writer guarantee; a torn line would produce a partial JSON object).
    ///
    /// Pattern: log(), log(), log_event(), log() -> flush -> read file.
    /// Expected file order: legacy(seq=0), legacy(seq=1), event(seq=2), legacy(seq=3).
    #[test]
    fn interleave_ordering_and_no_torn_lines() {
        let (_dir, path) = fresh_audit_path("sqe-audit-interleave.jsonl");
        let path_str = path.to_str().unwrap();

        let logger = AuditLogger::with_config(path_str, crate::audit::AuditFormat::Native).unwrap();

        // Send all four messages before calling flush so they queue up together
        // and exercise the interleaved-batch code path in the worker.
        logger.log(&test_entry());
        logger.log(&test_entry());
        logger.log_event(crate::audit::sample_query_event());
        logger.log(&test_entry());
        logger.flush();

        let content = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = content.lines().collect();
        assert_eq!(lines.len(), 4, "expected 4 lines, got:\n{content}");

        // Defect 2: every line must be valid JSON (no torn lines).
        let parsed: Vec<serde_json::Value> = lines
            .iter()
            .map(|l| {
                serde_json::from_str(l)
                    .unwrap_or_else(|e| panic!("line {l:?} is not valid JSON: {e}"))
            })
            .collect();

        // Extract seq from each line's integrity block.
        let seqs: Vec<u64> = parsed
            .iter()
            .map(|v| {
                v.get("integrity")
                    .and_then(|i| i.get("seq"))
                    .and_then(|s| s.as_u64())
                    .unwrap_or_else(|| panic!("missing integrity.seq in {v}"))
            })
            .collect();

        // Defect 1: seqs must be strictly increasing 0,1,2,3 in file order
        // (the event must not be stamped before the legacy entries that preceded it).
        assert_eq!(
            seqs,
            vec![0, 1, 2, 3],
            "seq must be 0,1,2,3 in file order; got {seqs:?}"
        );

        // Position check: line[2] is the canonical event (has "kind":"query"),
        // lines 0,1,3 are legacy flat entries (have "username" but no top-level "kind").
        let event_line = &parsed[2];
        assert_eq!(
            event_line.get("kind").and_then(|k| k.as_str()),
            Some("query"),
            "line 2 must be the log_event (kind:query), got: {event_line}"
        );
        for i in [0usize, 1, 3] {
            let line = &parsed[i];
            assert!(
                line.get("username").is_some(),
                "line {i} must be a legacy flat entry (has 'username'), got: {line}"
            );
            assert!(
                line.get("kind").is_none(),
                "line {i} must not have top-level 'kind' (legacy flat format), got: {line}"
            );
        }
    }

    #[test]
    fn both_format_writes_native_and_ocsf_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let logger =
            AuditLogger::with_config(path.to_str().unwrap(), crate::audit::AuditFormat::Both)
                .unwrap();
        logger.log_event(crate::audit::sample_query_event());
        logger.flush();
        let native = std::fs::read_to_string(&path).unwrap();
        let ocsf = std::fs::read_to_string(dir.path().join("audit.ocsf.jsonl")).unwrap();
        assert!(native.contains("\"kind\":\"query\""));
        assert!(ocsf.contains("\"class_uid\":6005"));
        // Every native record carries an integrity hash.
        assert!(native.contains("\"hash\":"));
    }

    /// A secret-bearing statement (CREATE SECRET, ATTACH, ...) takes the
    /// legacy redacting `log()` path. It used to reach `audit.jsonl` only, so
    /// an OCSF-only SIEM never saw it. It now also writes one OCSF line: the
    /// same redacted text, and the native record's hash as `metadata.uid`.
    #[test]
    fn a_legacy_entry_also_writes_one_ocsf_line_with_the_same_redacted_text_and_hash() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let logger =
            AuditLogger::with_config(path.to_str().unwrap(), crate::audit::AuditFormat::Both)
                .unwrap();
        let sql = "CREATE SECRET s (TYPE s3, KEY_ID 'AKIAEXAMPLE', SECRET 'topsecretvalue')";
        logger.log(&AuditEntry {
            timestamp: chrono::Utc::now().to_rfc3339(),
            username: "admin".into(),
            session_id: Some("sess-1".into()),
            query_hash: query_hash(sql),
            query_text: Some(sql.into()),
            query_text_len: None,
            statement_type: "create_secret".into(),
            duration_ms: 3,
            rows_returned: 0,
            status: "success".into(),
            client_ip: None,
            tables_touched: vec![],
            row_filters_applied: 0,
            columns_masked: vec![],
            columns_restricted: vec![],
            policy_denied: false,
        });
        logger.flush();

        let native_bytes = std::fs::read(&path).unwrap();
        crate::audit::verify_audit_bytes(&native_bytes).expect("native chain verifies");
        let native: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(&native_bytes).unwrap().trim()).unwrap();
        let ocsf_text =
            std::fs::read_to_string(dir.path().join("audit.ocsf.jsonl")).unwrap_or_default();
        let lines: Vec<&str> = ocsf_text.lines().filter(|l| !l.is_empty()).collect();
        assert_eq!(
            lines.len(),
            1,
            "one OCSF line for the legacy entry: {ocsf_text:?}"
        );
        let ocsf: serde_json::Value = serde_json::from_str(lines[0]).unwrap();

        assert_eq!(
            ocsf["metadata"]["uid"], native["integrity"]["hash"],
            "same chained record"
        );
        let text = ocsf["unmapped"]["query_text"].as_str().expect("query text");
        assert_eq!(
            text,
            native["query_text"].as_str().unwrap(),
            "same redacted text"
        );
        assert!(
            !ocsf_text.contains("topsecretvalue"),
            "secret never reaches OCSF: {ocsf_text}"
        );
        assert!(text.contains("[REDACTED]"), "{text}");
        assert_eq!(ocsf["status_id"], 1, "{ocsf}");
    }

    fn privacy_logger(path: &std::path::Path, privacy: AuditPrivacy) -> AuditLogger {
        AuditLogger::with_options(
            path.to_str().unwrap(),
            crate::audit::AuditFormat::Both,
            AuditLoggerOptions {
                privacy,
                ..AuditLoggerOptions::default()
            },
        )
        .unwrap()
    }

    /// `omit_query_text`: neither file holds the SQL, the hash, statement
    /// type and byte length stay, and the chain still verifies.
    #[test]
    fn omit_query_text_drops_the_sql_and_keeps_hash_and_length() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let privacy = AuditPrivacy {
            omit_query_text: true,
            ..AuditPrivacy::default()
        };
        let logger = privacy_logger(&path, privacy);
        let sql = "SELECT salary FROM hr.payroll WHERE name = 'Margot'";
        let mut ev = crate::audit::sample_query_event();
        ev.query = Some(crate::audit::QueryInfo {
            text: Some(sql.into()),
            query_hash: query_hash(sql),
            statement_type: "query".into(),
            text_len: None,
            query_fingerprint: None,
        });
        logger.log_event(ev);
        logger.flush();

        let native_bytes = std::fs::read(&path).unwrap();
        crate::audit::verify_audit_bytes(&native_bytes).expect("native chain verifies");
        let native_text = std::str::from_utf8(&native_bytes).unwrap();
        let ocsf_text = std::fs::read_to_string(dir.path().join("audit.ocsf.jsonl")).unwrap();
        for (name, text) in [("native", native_text), ("ocsf", ocsf_text.as_str())] {
            assert!(!text.contains("Margot"), "{name} holds the SQL: {text}");
            assert!(!text.contains("payroll"), "{name} holds the SQL: {text}");
        }

        let native: serde_json::Value = serde_json::from_str(native_text.trim()).unwrap();
        assert!(native["query"].get("text").is_none(), "{native}");
        assert_eq!(native["query"]["query_hash"], query_hash(sql));
        assert_eq!(native["query"]["statement_type"], "query");
        assert_eq!(native["query"]["text_len"], sql.len());

        let ocsf: serde_json::Value = serde_json::from_str(ocsf_text.trim()).unwrap();
        assert_eq!(ocsf["metadata"]["uid"], native["integrity"]["hash"]);
        assert!(ocsf["unmapped"].get("query_text").is_none(), "{ocsf}");
        assert_eq!(ocsf["unmapped"]["query_hash"], query_hash(sql));
        assert_eq!(ocsf["unmapped"]["query_text_len"], sql.len());
        // The actor is untouched unless omit_actor_identity is also set.
        assert_eq!(native["actor"]["email"], "alice@corp.example");
    }

    /// The legacy redacting path (secret-bearing statements) honours
    /// `omit_query_text` too, in both the native line and its OCSF twin.
    #[test]
    fn omit_query_text_covers_the_legacy_entry_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let privacy = AuditPrivacy {
            omit_query_text: true,
            ..AuditPrivacy::default()
        };
        let logger = privacy_logger(&path, privacy);
        let sql = "CREATE SECRET s (TYPE s3, KEY_ID 'AKIAEXAMPLE', SECRET 'topsecretvalue')";
        let mut entry = test_entry();
        entry.query_hash = query_hash(sql);
        entry.query_text = Some(sql.into());
        entry.statement_type = "create_secret".into();
        logger.log(&entry);
        logger.flush();

        let native_bytes = std::fs::read(&path).unwrap();
        crate::audit::verify_audit_bytes(&native_bytes).expect("native chain verifies");
        let native: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(&native_bytes).unwrap().trim()).unwrap();
        assert!(native.get("query_text").is_none(), "{native}");
        assert_eq!(native["query_text_len"], sql.len());
        assert_eq!(native["query_hash"], query_hash(sql));

        let ocsf_text = std::fs::read_to_string(dir.path().join("audit.ocsf.jsonl")).unwrap();
        assert!(!ocsf_text.contains("SECRET"), "{ocsf_text}");
        let ocsf: serde_json::Value = serde_json::from_str(ocsf_text.trim()).unwrap();
        assert_eq!(ocsf["metadata"]["uid"], native["integrity"]["hash"]);
        assert_eq!(ocsf["unmapped"]["query_text_len"], sql.len());
    }

    /// `omit_actor_identity` drops email and roles; username and subject stay
    /// so the record still names who ran the statement.
    #[test]
    fn omit_query_text_and_actor_identity_keep_username_and_subject() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let privacy = AuditPrivacy {
            omit_query_text: true,
            omit_actor_identity: true,
        };
        let logger = privacy_logger(&path, privacy);
        let ev = crate::audit::sample_query_event();
        let username = ev.actor.username.clone();
        let subject = ev.actor.subject.clone();
        logger.log_event(ev);
        logger.flush();

        let native_bytes = std::fs::read(&path).unwrap();
        crate::audit::verify_audit_bytes(&native_bytes).expect("native chain verifies");
        let native: serde_json::Value =
            serde_json::from_str(std::str::from_utf8(&native_bytes).unwrap().trim()).unwrap();
        assert!(native["actor"].get("email").is_none(), "{native}");
        assert!(native["actor"].get("roles").is_none(), "{native}");
        assert_eq!(native["actor"]["username"], username);
        assert_eq!(native["actor"]["subject"], serde_json::json!(subject));

        let ocsf_text = std::fs::read_to_string(dir.path().join("audit.ocsf.jsonl")).unwrap();
        assert!(!ocsf_text.contains("alice@corp.example"), "{ocsf_text}");
        assert!(!ocsf_text.contains("analyst"), "{ocsf_text}");
    }

    #[test]
    fn gdpr_tagged_column_is_masked_in_written_log() {
        use std::collections::HashMap;
        struct Stub;
        impl crate::audit::TagLookup for Stub {
            fn column_tags(
                &self,
                _c: Option<&str>,
                _n: &[String],
                _t: &str,
            ) -> Option<HashMap<String, Vec<String>>> {
                let mut m = HashMap::new();
                m.insert("email".to_string(), vec!["gdpr".to_string()]);
                Some(m)
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let logger =
            AuditLogger::with_config(path.to_str().unwrap(), crate::audit::AuditFormat::Native)
                .unwrap()
                .with_gdpr(
                    vec!["gdpr".into()],
                    crate::audit::GdprIdentifierMode::Tokenize,
                    "salt".into(),
                    std::sync::Arc::new(Stub),
                );
        let mut ev = crate::audit::sample_query_event();
        ev.resources = vec![crate::audit::Resource {
            catalog: Some("polaris".into()),
            namespace: vec!["hr".into()],
            name: "users".into(),
            object_type: crate::audit::ObjectType::Table,
        }];
        ev.query = Some(crate::audit::QueryInfo {
            text: Some("SELECT id FROM users WHERE email = 'alice@x.io'".into()),
            query_hash: "h".into(),
            statement_type: "query".into(),
            text_len: None,
            query_fingerprint: None,
        });
        logger.log_event(ev);
        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap();
        // Parse the written line as JSON so we can check the right fields.
        let line = content.lines().next().expect("at least one line written");
        let v: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|e| panic!("line is not valid JSON: {e}\n{line}"));
        // The query text must not contain the GDPR column identifier or its value.
        let query_text = v["query"]["text"].as_str().unwrap_or("");
        assert!(
            !query_text.contains("alice@x.io"),
            "GDPR value leaked in query.text: {query_text}"
        );
        assert!(
            !query_text.contains("email"),
            "GDPR column identifier leaked in query.text: {query_text}"
        );
        // Actor identity must be preserved: GDPR masking applies only to queried
        // table columns, not to the authenticated user's own identity.
        let actor_email = v["actor"]["email"].as_str().unwrap_or("");
        assert_eq!(
            actor_email, "alice@corp.example",
            "actor.email must survive GDPR masking (OCSF accountability requirement)"
        );
    }

    /// Regression guard for the PII redaction regression fixed in this commit.
    ///
    /// Without GDPR config (`with_gdpr` not called), `log_event` must STILL
    /// apply `redact_pii` to `query.text` before writing. Prior to the fix,
    /// the redact_pii call was inside `apply_gdpr_masking` which was only
    /// invoked when GDPR was configured, so deployments without GDPR leaked
    /// email/SSN/phone/card literals from WHERE clauses to the audit log.
    #[test]
    fn log_event_redacts_pii_without_gdpr_config() {
        let (_dir, path) = fresh_audit_path("sqe-audit-log-event-pii.jsonl");
        let path_str = path.to_str().unwrap();

        // No .with_gdpr() call: GDPR masking is NOT configured.
        let logger = AuditLogger::with_config(path_str, crate::audit::AuditFormat::Native).unwrap();

        let mut ev = crate::audit::sample_query_event();
        ev.query = Some(crate::audit::QueryInfo {
            text: Some("SELECT id FROM users WHERE email = 'leak@example.com'".into()),
            query_hash: "h".into(),
            statement_type: "query".into(),
            text_len: None,
            query_fingerprint: None,
        });
        logger.log_event(ev);
        logger.flush();

        let content = std::fs::read_to_string(&path).unwrap();
        let line = content.lines().next().expect("at least one line written");
        let v: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|e| panic!("line is not valid JSON: {e}\n{line}"));

        // PII must not appear in the written audit line.
        assert!(
            !content.contains("leak@example.com"),
            "PII leaked in audit log (no-GDPR path): {content}"
        );
        // redact_pii replaces emails with [EMAIL].
        let query_text = v["query"]["text"].as_str().unwrap_or("");
        assert!(
            query_text.contains("[EMAIL]"),
            "redact_pii must replace email with [EMAIL], got: {query_text}"
        );
    }

    #[test]
    fn unknown_tag_state_falls_back_to_literal_stripping() {
        use std::collections::HashMap;
        struct Unknown;
        impl crate::audit::TagLookup for Unknown {
            fn column_tags(
                &self,
                _c: Option<&str>,
                _n: &[String],
                _t: &str,
            ) -> Option<HashMap<String, Vec<String>>> {
                None
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let logger =
            AuditLogger::with_config(path.to_str().unwrap(), crate::audit::AuditFormat::Native)
                .unwrap()
                .with_gdpr(
                    vec!["gdpr".into()],
                    crate::audit::GdprIdentifierMode::Tokenize,
                    "salt".into(),
                    std::sync::Arc::new(Unknown),
                );
        let mut ev = crate::audit::sample_query_event();
        ev.resources = vec![crate::audit::Resource {
            catalog: None,
            namespace: vec![],
            name: "users".into(),
            object_type: crate::audit::ObjectType::Table,
        }];
        ev.query = Some(crate::audit::QueryInfo {
            text: Some("SELECT id FROM users WHERE ssn = '123-45-6789'".into()),
            query_hash: "h".into(),
            statement_type: "query".into(),
            text_len: None,
            query_fingerprint: None,
        });
        logger.log_event(ev);
        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            !content.contains("123-45-6789"),
            "literal survived unknown-tag fallback: {content}"
        );
    }

    /// Regression test for the fail-open GDPR masking bug (MUST-FIX 1).
    ///
    /// Scenario: resource A returns `Some({"email": ["gdpr"]})` (known GDPR column)
    /// and resource B returns `None` (unknown tag state). The query text contains a
    /// free-form literal tied to resource B that is NOT an email, SSN, phone, or card
    /// (so `redact_pii` alone would not catch it). Under the buggy guard
    /// `fallback && masked_cols.is_empty()`, `masked_cols` is non-empty (from A), so
    /// the condition is false and `strip_sql_literals` is skipped -- the literal
    /// `'topsecret'` survives to the log. After the fix (`if fallback`), the strip
    /// always runs when any resource is unknown, regardless of masked_cols.
    ///
    /// This test MUST fail on the old `&& masked_cols.is_empty()` guard and pass
    /// after the fix.
    #[test]
    fn gdpr_fail_closed_on_mixed_known_and_unknown_resources() {
        use std::collections::HashMap;
        struct MixedStub;
        impl crate::audit::TagLookup for MixedStub {
            fn column_tags(
                &self,
                _c: Option<&str>,
                _n: &[String],
                table: &str,
            ) -> Option<HashMap<String, Vec<String>>> {
                if table == "a" {
                    let mut m = HashMap::new();
                    m.insert("email".to_string(), vec!["gdpr".to_string()]);
                    Some(m)
                } else {
                    // table "b" has unknown tag state: triggers the fallback path.
                    None
                }
            }
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("audit.jsonl");
        let logger =
            AuditLogger::with_config(path.to_str().unwrap(), crate::audit::AuditFormat::Native)
                .unwrap()
                .with_gdpr(
                    vec!["gdpr".into()],
                    crate::audit::GdprIdentifierMode::Tokenize,
                    "salt".into(),
                    std::sync::Arc::new(MixedStub),
                );
        let mut ev = crate::audit::sample_query_event();
        ev.resources = vec![
            crate::audit::Resource {
                catalog: None,
                namespace: vec!["hr".into()],
                name: "a".into(),
                object_type: crate::audit::ObjectType::Table,
            },
            crate::audit::Resource {
                catalog: None,
                namespace: vec!["ops".into()],
                name: "b".into(),
                object_type: crate::audit::ObjectType::Table,
            },
        ];
        // The literal 'topsecret' is tied to table b (unknown state). It is NOT
        // an email, SSN, phone, card, or secret-keyword, so redact_pii alone will
        // not catch it. The fail-closed strip must remove it.
        ev.query = Some(crate::audit::QueryInfo {
            text: Some(
                "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE b.note = 'topsecret'".into(),
            ),
            query_hash: "h".into(),
            statement_type: "query".into(),
            text_len: None,
            query_fingerprint: None,
        });
        logger.log_event(ev);
        logger.flush();
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            !content.contains("topsecret"),
            "free-form literal from unknown-state resource survived fail-closed strip: {content}"
        );
    }

    /// Verifies `with_export_spool`: a canonical event written via `log_event` is
    /// readable from the spool file AFTER an explicit `flush()` call while the
    /// logger is still alive.
    ///
    /// The spool sink is backed by a `BufWriter`, so `flush()` is the ONLY mechanism
    /// that makes records durable before the logger is dropped. This test must fail
    /// if `flush_sinks` does not flush the spool sink.
    ///
    /// The spool must also contain a valid OCSF record with `class_uid` and a stamped
    /// `metadata.sequence` value, confirming the spool is written AFTER `chain.stamp`.
    /// The compactor truncates only when the acked offset covers the whole
    /// file. An offset one byte short means unshipped data: leave it alone.
    #[test]
    fn spool_compactor_truncates_only_a_fully_shipped_spool() {
        let dir = tempfile::tempdir().unwrap();
        let native_path = dir.path().join("audit.jsonl");
        let spool_path = dir.path().join("audit.spool.jsonl");
        let spool = spool_path.to_str().unwrap();
        let logger = AuditLogger::with_config(
            native_path.to_str().unwrap(),
            crate::audit::AuditFormat::Native,
        )
        .unwrap()
        .with_export_spool(spool)
        .unwrap();
        let compactor = logger.spool_compactor(spool);

        logger.log_event(crate::audit::sample_query_event());
        logger.flush();
        let len = std::fs::metadata(&spool_path).unwrap().len();
        assert!(len > 0);

        assert!(!compactor.compact_if_drained(len - 1).unwrap());
        assert_eq!(std::fs::metadata(&spool_path).unwrap().len(), len);

        assert!(compactor.compact_if_drained(len).unwrap());
        assert_eq!(std::fs::metadata(&spool_path).unwrap().len(), 0);

        // The writer keeps appending from offset 0 after the truncate.
        logger.log_event(crate::audit::sample_query_event());
        logger.flush();
        let after = std::fs::read_to_string(&spool_path).unwrap();
        assert_eq!(
            after.lines().count(),
            1,
            "one fresh record, no hole: {after:?}"
        );
        assert!(after.starts_with('{'), "no NUL padding before the record");
    }

    #[test]
    fn with_export_spool_writes_ocsf_to_spool_and_native_to_primary() {
        let dir = tempfile::tempdir().unwrap();
        let native_path = dir.path().join("audit.jsonl");
        let spool_path = dir.path().join("audit.spool.jsonl");

        let logger = AuditLogger::with_config(
            native_path.to_str().unwrap(),
            crate::audit::AuditFormat::Native,
        )
        .unwrap()
        .with_export_spool(spool_path.to_str().unwrap())
        .unwrap();

        logger.log_event(crate::audit::sample_query_event());

        // Explicit flush() while the logger is still alive. The spool is backed by
        // BufWriter, so the record is not on disk yet. flush() must flush the spool
        // BufWriter. Do NOT drop `logger` before reading - that would prove drop
        // flushes, not flush().
        logger.flush();

        // Primary file: native JSON with kind and integrity hash.
        let native = std::fs::read_to_string(&native_path).unwrap();
        assert!(
            native.contains("\"kind\":\"query\""),
            "native file must contain canonical event; got: {native}"
        );
        assert!(
            native.contains("\"hash\":"),
            "native file must contain integrity hash; got: {native}"
        );

        // Spool file: OCSF format with class_uid and stamped metadata.sequence.
        // Read while `logger` is still alive to prove flush() made the record durable.
        let spool = std::fs::read_to_string(&spool_path).unwrap();
        assert!(
            !spool.is_empty(),
            "spool must be non-empty after flush() while logger is alive (flush_sinks must flush the spool BufWriter)"
        );
        let spool_line = spool
            .lines()
            .next()
            .expect("spool must have at least one line");
        let v: serde_json::Value = serde_json::from_str(spool_line)
            .unwrap_or_else(|e| panic!("spool line is not valid JSON: {e}\n{spool_line}"));

        assert_eq!(
            v.get("class_uid").and_then(|c| c.as_i64()),
            Some(6005),
            "spool must contain OCSF class_uid 6005 (datastore_activity); got: {v}"
        );
        let seq = v.pointer("/metadata/sequence").and_then(|s| s.as_u64());
        assert!(
            seq.is_some(),
            "spool line must contain metadata.sequence (written after chain.stamp); got: {v}"
        );

        // `logger` is still live here - the spool was made readable by flush(), not by drop.
        drop(logger);
    }

    fn read_native_events(path: &std::path::Path) -> Vec<crate::audit::AuditEvent> {
        let content = std::fs::read_to_string(path).unwrap_or_default();
        content
            .lines()
            .filter(|l| !l.trim().is_empty())
            .filter_map(|l| serde_json::from_str(l).ok())
            .collect()
    }

    #[test]
    fn resume_across_restart_verifies_full_chain() {
        let (_dir, path) = fresh_audit_path("sqe-audit-resume.jsonl");
        let path_str = path.to_str().unwrap();

        {
            let logger = AuditLogger::new(path_str).unwrap();
            for _ in 0..3 {
                logger.log_event(crate::audit::sample_query_event());
            }
            logger.flush();
        }

        {
            let logger = AuditLogger::new(path_str).unwrap();
            for _ in 0..2 {
                logger.log_event(crate::audit::sample_query_event());
            }
            logger.flush();
        }

        let events = read_native_events(&path);
        assert_eq!(events.len(), 5, "expected 5 events, got {events:?}");
        assert_eq!(events[0].integrity.seq, 0);
        assert_eq!(events[4].integrity.seq, 4);
        crate::audit::verify_chain(&events).expect("chain must verify across restart");
    }

    #[test]
    fn truncate_tail_then_resume_reports_break() {
        let (_dir, path) = fresh_audit_path("sqe-audit-truncate.jsonl");
        let path_str = path.to_str().unwrap();

        {
            let logger = AuditLogger::new(path_str).unwrap();
            for _ in 0..5 {
                logger.log_event(crate::audit::sample_query_event());
            }
            logger.flush();
        }

        let original = std::fs::read_to_string(&path).unwrap();
        let lines: Vec<&str> = original.lines().collect();
        assert_eq!(lines.len(), 5);
        // Keep events 0-3 and tear event 4 so the tail is unparseable.
        let mut torn = lines[..4].join("\n");
        torn.push_str("\n{\"kind\":\"query\",\"integrity\":");
        std::fs::write(&path, torn).unwrap();

        {
            let logger = AuditLogger::new(path_str).unwrap();
            logger.log_event(crate::audit::sample_query_event());
            logger.flush();
        }

        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            content.contains("BROKEN:"),
            "resume must stamp BROKEN prev_hash, got {content}"
        );
        let events = read_native_events(&path);
        let err = crate::audit::verify_chain(&events).expect_err("torn tail must break the chain");
        match err {
            crate::audit::ChainError::SeqGap { expected, found } => {
                assert_eq!(
                    expected, 4,
                    "gap should be at seq 4 (the torn 5th event), found {found}"
                );
            }
            crate::audit::ChainError::BrokenLink { seq } => {
                assert!(seq == 0 || seq == 4 || seq == 5, "break at seq {seq}");
            }
            other => panic!("unexpected chain error: {other:?}"),
        }
    }

    /// Logger that rotates after every write: one event per rotated file.
    fn rotating_logger(
        path: &std::path::Path,
        format: AuditFormat,
        max_files: usize,
    ) -> AuditLogger {
        AuditLogger::with_options(
            path.to_str().unwrap(),
            format,
            AuditLoggerOptions {
                rotation: AuditRotation {
                    max_file_bytes: 1,
                    max_files,
                    min_free_bytes: 0,
                },
                ..AuditLoggerOptions::default()
            },
        )
        .unwrap()
    }

    fn verify_file(path: &std::path::Path) -> crate::audit::AuditVerifyReport {
        crate::audit::verify_audit_bytes(&std::fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn rotation_carries_the_chain_across_files() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        // An external logrotate file is not one of our generations.
        std::fs::write(path.with_file_name("audit.jsonl.1"), "x\n").unwrap();
        {
            let logger = rotating_logger(&path, AuditFormat::Native, 0);
            for _ in 0..4 {
                logger.log_event(crate::audit::sample_query_event());
                logger.flush();
            }
        }
        let rotated = rotated_audit_files(&path);
        assert_eq!(
            rotated.iter().map(|(g, _)| *g).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
        let reports: Vec<_> = rotated.iter().map(|(_, p)| verify_file(p)).collect();
        assert!(reports[0].starts_at_genesis());
        for pair in reports.windows(2) {
            assert_eq!(
                crate::audit::link_rotated_reports(&pair[0], &pair[1]),
                Ok(None)
            );
        }
        assert_eq!(reports[3].last_seq, 3);
    }

    #[test]
    fn restart_on_an_empty_active_file_resumes_from_the_newest_rotated_file() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        {
            let logger = rotating_logger(&path, AuditFormat::Native, 0);
            for _ in 0..2 {
                logger.log_event(crate::audit::sample_query_event());
                logger.flush();
            }
        }
        {
            let logger = AuditLogger::new(path.to_str().unwrap()).unwrap();
            logger.log_event(crate::audit::sample_query_event());
            logger.flush();
        }
        let (_, newest) = rotated_audit_files(&path).pop().unwrap();
        let active = verify_file(&path);
        assert_eq!(active.records, 1, "no AuditResume record expected");
        assert_eq!(
            crate::audit::link_rotated_reports(&verify_file(&newest), &active),
            Ok(None)
        );
        assert_eq!(active.first_seq, 2);
    }

    #[test]
    fn torn_active_file_still_breaks_when_rotated_files_exist() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        {
            let logger = rotating_logger(&path, AuditFormat::Native, 0);
            logger.log_event(crate::audit::sample_query_event());
            logger.flush();
        }
        std::fs::write(&path, "{\"kind\":\"query\",\"integrity\":").unwrap();
        {
            let logger = AuditLogger::new(path.to_str().unwrap()).unwrap();
            logger.log_event(crate::audit::sample_query_event());
            logger.flush();
        }
        let content = std::fs::read_to_string(&path).unwrap();
        assert!(
            content.contains("BROKEN:"),
            "a torn active file must not resume from a rotated one: {content}"
        );
    }

    #[test]
    fn both_format_rotates_the_ocsf_file_at_the_same_generation() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        {
            let logger = rotating_logger(&path, AuditFormat::Both, 0);
            for _ in 0..2 {
                logger.log_event(crate::audit::sample_query_event());
                logger.flush();
            }
        }
        let ocsf = ocsf_path_from(&path);
        for g in [1, 2] {
            let rotated = rotated_path(&ocsf, g);
            let text = std::fs::read_to_string(&rotated).unwrap();
            assert_eq!(text.lines().count(), 1, "{}", rotated.display());
            assert!(rotated_path(&path, g).exists());
        }
        assert_eq!(std::fs::metadata(&ocsf).unwrap().len(), 0);
    }

    #[test]
    fn max_files_deletes_the_oldest_generations() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        {
            let logger = rotating_logger(&path, AuditFormat::Both, 2);
            for _ in 0..4 {
                logger.log_event(crate::audit::sample_query_event());
                logger.flush();
            }
        }
        // Prune records are chained writes too, so they rotate as well; the
        // newest two generations are what is left.
        let kept: Vec<u64> = rotated_audit_files(&path).iter().map(|(g, _)| *g).collect();
        assert_eq!(kept.len(), 2, "{kept:?}");
        assert_eq!(kept[1], kept[0] + 1);
        let ocsf = ocsf_path_from(&path);
        for g in 1..kept[0] {
            assert!(!rotated_path(&path, g).exists() && !rotated_path(&ocsf, g).exists());
        }
        assert!(kept.iter().all(|g| rotated_path(&ocsf, *g).exists()));
        // What is left still chains, from a non-genesis start.
        let first = verify_file(&rotated_path(&path, kept[0]));
        assert!(!first.starts_at_genesis());
        assert_eq!(
            crate::audit::link_rotated_reports(&first, &verify_file(&rotated_path(&path, kept[1]))),
            Ok(None)
        );
    }

    #[test]
    fn low_disk_deletes_oldest_generations_but_never_the_newest() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        let ocsf = ocsf_path_from(&path);
        for g in 1..=4 {
            std::fs::write(rotated_path(&path, g), "x\n").unwrap();
            std::fs::write(rotated_path(&ocsf, g), "x\n").unwrap();
        }
        // Enough room: nothing goes.
        assert_eq!(prune_for_free_space(&path, &ocsf, 100, |_| Some(100)), None);
        assert_eq!(rotated_audit_files(&path).len(), 4);
        // Floor met after two deletions.
        let calls = std::cell::Cell::new(0u64);
        let note = prune_for_free_space(&path, &ocsf, 100, |_| {
            calls.set(calls.get() + 1);
            Some(if calls.get() > 2 { 100 } else { 0 })
        })
        .unwrap();
        assert!(note.contains("[1, 2]"), "{note}");
        let kept: Vec<u64> = rotated_audit_files(&path).iter().map(|(g, _)| *g).collect();
        assert_eq!(kept, vec![3, 4]);
        assert!(!rotated_path(&ocsf, 1).exists() && rotated_path(&ocsf, 3).exists());
        // Disk never recovers: everything but the newest goes.
        prune_for_free_space(&path, &ocsf, 100, |_| Some(0)).unwrap();
        let kept: Vec<u64> = rotated_audit_files(&path).iter().map(|(g, _)| *g).collect();
        assert_eq!(kept, vec![4]);
        assert_eq!(prune_for_free_space(&path, &ocsf, 100, |_| Some(0)), None);
        // Off: never deletes.
        assert_eq!(prune_for_free_space(&path, &ocsf, 0, |_| Some(0)), None);
    }

    #[test]
    fn deleting_rotated_files_is_recorded_in_the_chain() {
        let (_dir, path) = fresh_audit_path("audit.jsonl");
        {
            let logger = rotating_logger(&path, AuditFormat::Native, 1);
            for _ in 0..3 {
                logger.log_event(crate::audit::sample_query_event());
                logger.flush();
            }
        }
        // Each pruning rotation writes a Maintenance record into the new file.
        let all: Vec<crate::audit::AuditEvent> = rotated_audit_files(&path)
            .iter()
            .flat_map(|(_, p)| read_native_events(p))
            .chain(read_native_events(&path))
            .collect();
        let pruned: Vec<_> = all
            .iter()
            .filter(|e| matches!(e.kind, AuditKind::Maintenance))
            .collect();
        assert!(!pruned.is_empty(), "no prune record in {all:?}");
        match &pruned[0].outcome {
            Outcome::Failure {
                error_code,
                message,
                ..
            } => {
                assert_eq!(error_code.as_deref(), Some("PRUNED"));
                assert!(message.as_deref().unwrap().contains("max_files=1"));
            }
            other => panic!("unexpected outcome {other:?}"),
        }
    }

    #[test]
    fn full_queue_increments_dropped_metric() {
        use prometheus::{IntCounterVec, Opts};
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        let dropped = IntCounterVec::new(
            Opts::new(
                "sqe_audit_events_dropped_total_queue_test",
                "audit events dropped in unit test",
            ),
            &["reason"],
        )
        .unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_w = Arc::clone(&stop);
        let (tx, rx) = std::sync::mpsc::sync_channel::<AuditMsg>(1);
        let worker = std::thread::spawn(move || {
            let _first = rx.recv();
            while !stop_w.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(10));
            }
            drop(rx);
        });
        let logger = AuditLogger {
            tx: Some(tx),
            worker: Mutex::new(Some(worker)),
            fail_mode: AuditFailMode::Open,
            writable: Arc::new(AtomicBool::new(true)),
            dropped: Some(dropped.clone()),
            gdpr: Arc::new(Mutex::new(None)),
            spool_sink: Arc::new(Mutex::new(None)),
            privacy: AuditPrivacy::default(),
        };

        logger.log_event(crate::audit::sample_query_event());
        std::thread::sleep(Duration::from_millis(30));
        logger.log_event(crate::audit::sample_query_event());
        logger.log_event(crate::audit::sample_query_event());

        assert!(
            dropped.with_label_values(&["queue_full"]).get() >= 1,
            "expected queue_full drops, got {}",
            dropped.with_label_values(&["queue_full"]).get()
        );

        stop.store(true, Ordering::Relaxed);
        drop(logger);
    }
}
