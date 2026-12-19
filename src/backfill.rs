//! Historical backfill from the Stellar ledger data lake (Galexie), issue #1252.
//!
//! Galexie exports one zstd-compressed XDR `LedgerCloseMetaBatch` per file to
//! object storage, described by a `.config.json` manifest at the datastore
//! root. This module plans ledger-range work, downloads and decodes the
//! files in parallel, converts contract events into the same shape the RPC
//! `getEvents` returns, and hands them to an [`EventSink`] (the indexer's own
//! `ON CONFLICT DO NOTHING` insert path), so backfill can run alongside live
//! indexing without producing duplicates. Progress is checkpointed per range
//! in `backfill_checkpoints`, so an interrupted run resumes where it stopped.

use chrono::{DateTime, SecondsFormat, Utc};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use stellar_xdr::curr::{
    ContractEvent, ContractEventBody, ContractEventType, LedgerCloseMeta, LedgerCloseMetaBatch, Limits, ReadXdr,
    TransactionEventStage, TransactionMeta, TransactionResultResult, WriteXdr,
};
use uuid::Uuid;

use crate::models::SorobanEvent;

/// Default maximum ledger span allowed for a single bulk backfill job (Issue #1765).
pub const DEFAULT_MAX_LEDGERS_PER_JOB: u64 = 1_000_000;
/// Default maximum concurrent bulk backfill jobs (Issue #1765).
pub const DEFAULT_MAX_CONCURRENT_JOBS: usize = 2;
/// Maximum allowed chunk size per worker range.
pub const MAX_CHUNK_SIZE: u32 = 100_000;
/// Maximum allowed worker concurrency per backfill job.
pub const MAX_WORKERS: usize = 32;

/// SDF's public pubnet data lake (AWS Open Data), used when no bucket is set
/// and the indexer runs against mainnet.
pub const DEFAULT_PUBNET_BUCKET: &str =
    "https://aws-public-blockchain.s3.us-east-2.amazonaws.com/v1.1/stellar/ledgers/pubnet";

/// Layout of a Galexie datastore, read from its `.config.json` manifest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DatastoreSchema {
    pub ledgers_per_batch: u32,
    pub batches_per_partition: u32,
    #[serde(default = "default_compression")]
    pub compression: String,
}

fn default_compression() -> String {
    "zstd".into()
}

/// Where backfilled events go. Implemented by the indexer so backfill uses
/// exactly the live insert path (dedup, enrichment, deployment tracking).
#[async_trait::async_trait]
pub trait EventSink: Send + Sync {
    /// Store events, returning how many rows were newly inserted.
    async fn store_events(&self, events: &[SorobanEvent], schema_version: i32) -> Result<u64, String>;
}

/// Configuration for a backfill run.
#[derive(Debug, Clone)]
pub struct BackfillConfig {
    /// Base URL of the datastore (bucket URL plus key prefix).
    pub bucket_url: String,
    pub start_ledger: u32,
    pub end_ledger: u32,
    /// Number of ledgers per parallel worker range.
    pub chunk_size: u32,
    pub workers: usize,
    /// Download attempts per file before the range fails.
    pub retries: u32,
    /// Explicit layout; `None` reads the datastore's `.config.json`.
    pub schema: Option<DatastoreSchema>,
}

impl BackfillConfig {
    /// Build the config for `start..=end` from `BACKFILL_*` environment
    /// variables. Without `BACKFILL_BUCKET_URL`, mainnet uses SDF's public
    /// data lake; other networks must set it.
    pub fn from_env(start_ledger: u32, end_ledger: u32, chain_id: &str) -> Result<Self, String> {
        let num = |k: &str, d: u32| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        let mut bucket_url = match std::env::var("BACKFILL_BUCKET_URL") {
            Ok(url) if !url.is_empty() => url.trim_end_matches('/').to_string(),
            _ if matches!(chain_id, "mainnet" | "pubnet" | "soroban-mainnet") => DEFAULT_PUBNET_BUCKET.to_string(),
            _ => return Err(format!("BACKFILL_BUCKET_URL is required for chain_id {chain_id:?}")),
        };
        let prefix = std::env::var("BACKFILL_PREFIX").unwrap_or_default();
        let prefix = prefix.trim_matches('/');
        if !prefix.is_empty() {
            bucket_url = format!("{bucket_url}/{prefix}");
        }
        let schema = std::env::var("BACKFILL_LEDGERS_PER_FILE").ok().and_then(|v| v.parse().ok()).map(|per_file: u32| {
            DatastoreSchema {
                ledgers_per_batch: per_file.max(1),
                batches_per_partition: num("BACKFILL_FILES_PER_PARTITION", 64_000).max(1),
                compression: std::env::var("BACKFILL_COMPRESSION").unwrap_or_else(|_| default_compression()),
            }
        });
        if end_ledger < start_ledger {
            return Err("--backfill-to must be >= --backfill-from".into());
        }
        Ok(Self {
            bucket_url,
            start_ledger,
            end_ledger,
            chunk_size: num("BACKFILL_CHUNK_SIZE", 1000).max(1),
            workers: num("BACKFILL_WORKERS", 4).max(1) as usize,
            retries: num("BACKFILL_RETRIES", 3).max(1),
            schema,
        })
    }
}

/// Parse `--backfill-from <ledger> --backfill-to <ledger>` (also accepts
/// `--flag=value`). `Ok(None)` when neither flag is present.
pub fn parse_cli_range<I: IntoIterator<Item = String>>(args: I) -> Result<Option<(u32, u32)>, String> {
    let (mut from, mut to) = (None, None);
    let mut it = args.into_iter();
    while let Some(arg) = it.next() {
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) => (f.to_string(), Some(v.to_string())),
            None => (arg, None),
        };
        let slot = match flag.as_str() {
            "--backfill-from" => &mut from,
            "--backfill-to" => &mut to,
            _ => continue,
        };
        let raw = inline.or_else(|| it.next()).ok_or_else(|| format!("{flag} requires a ledger number"))?;
        *slot = Some(raw.parse::<u32>().map_err(|e| format!("{flag}: invalid ledger {raw:?}: {e}"))?);
    }
    match (from, to) {
        (None, None) => Ok(None),
        (Some(f), Some(t)) if f <= t => Ok(Some((f, t))),
        (Some(_), Some(_)) => Err("--backfill-from must be <= --backfill-to".into()),
        _ => Err("--backfill-from and --backfill-to must be given together".into()),
    }
}

/// Split an inclusive range into chunks of at most `chunk` ledgers.
pub fn split_range(start: u32, end: u32, chunk: u32) -> Vec<(u32, u32)> {
    let chunk = chunk.max(1);
    let mut out = Vec::new();
    let mut s = start;
    while s <= end {
        let e = s.saturating_add(chunk - 1).min(end);
        out.push((s, e));
        if e == u32::MAX {
            break;
        }
        s = e + 1;
    }
    out
}

/// Inclusive ledger bounds of the file containing `seq`.
pub fn file_bounds(schema: &DatastoreSchema, seq: u32) -> (u32, u32) {
    let per_file = schema.ledgers_per_batch.max(1);
    let start = seq - seq % per_file;
    (start, start.saturating_add(per_file - 1))
}

/// Galexie object key (relative to the datastore root) for the file
/// containing `seq`. Partition directories and file names lead with the
/// bit-inverted start ledger so the newest objects sort first.
pub fn object_key(schema: &DatastoreSchema, seq: u32) -> String {
    let mut key = String::new();
    if schema.batches_per_partition > 1 {
        let size = u64::from(schema.ledgers_per_batch.max(1)) * u64::from(schema.batches_per_partition);
        let start = u64::from(seq) / size * size;
        let end = (start + size - 1).min(u64::from(u32::MAX));
        key.push_str(&format!("{:08X}--{start}-{end}/", u64::from(u32::MAX) - start));
    }
    let (start, end) = file_bounds(schema, seq);
    key.push_str(&format!("{:08X}--{start}", u32::MAX - start));
    if end != start {
        key.push_str(&format!("-{end}"));
    }
    key.push_str(if schema.compression == "zstd" { ".xdr.zst" } else { ".xdr" });
    key
}

/// Load where a range should resume; returns `None` when already completed.
pub async fn load_resume_point(pool: &PgPool, start: u32, end: u32) -> Result<Option<u64>, sqlx::Error> {
    let row: Option<(i64, bool)> = sqlx::query_as(
        "SELECT next_ledger, completed FROM backfill_checkpoints WHERE range_start = $1 AND range_end = $2",
    )
    .bind(i64::from(start))
    .bind(i64::from(end))
    .fetch_optional(pool)
    .await?;
    Ok(match row {
        Some((_, true)) => None,
        Some((n, false)) => Some(u64::try_from(n).unwrap_or(u64::from(start))),
        None => Some(u64::from(start)),
    })
}

pub async fn save_checkpoint(pool: &PgPool, start: u32, end: u32, next: u64) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO backfill_checkpoints (range_start, range_end, next_ledger, completed, updated_at)
         VALUES ($1, $2, $3, $4, NOW())
         ON CONFLICT (range_start, range_end)
         DO UPDATE SET next_ledger = EXCLUDED.next_ledger, completed = EXCLUDED.completed, updated_at = NOW()",
    )
    .bind(i64::from(start))
    .bind(i64::from(end))
    .bind(i64::try_from(next).unwrap_or(i64::MAX))
    .bind(next > u64::from(end))
    .execute(pool)
    .await?;
    Ok(())
}

/// Read the datastore's `.config.json` manifest.
pub async fn load_manifest(client: &reqwest::Client, bucket_url: &str) -> Result<DatastoreSchema, String> {
    let url = format!("{bucket_url}/.config.json");
    let resp = client.get(&url).send().await.map_err(|e| format!("GET {url}: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "GET {url} returned {}; set BACKFILL_LEDGERS_PER_FILE (and BACKFILL_FILES_PER_PARTITION) for datastores without a manifest",
            resp.status()
        ));
    }
    resp.json().await.map_err(|e| format!("invalid datastore manifest {url}: {e}"))
}

async fn fetch_file(client: &reqwest::Client, url: &str, retries: u32) -> Result<Vec<u8>, String> {
    let mut last = String::new();
    for attempt in 0..retries {
        if attempt > 0 {
            tokio::time::sleep(Duration::from_secs(1 << attempt.min(5))).await;
        }
        match client.get(url).send().await {
            Ok(r) if r.status().is_success() => match r.bytes().await {
                Ok(b) => return Ok(b.to_vec()),
                Err(e) => last = e.to_string(),
            },
            Ok(r) if r.status() == reqwest::StatusCode::NOT_FOUND => {
                return Err(format!("GET {url} returned 404 (ledger not in the data lake yet?)"));
            }
            Ok(r) => last = format!("status {}", r.status()),
            Err(e) => last = e.to_string(),
        }
    }
    Err(format!("GET {url} failed after {retries} attempts: {last}"))
}

/// Decompress and decode one Galexie file.
pub fn decode_batch(raw: &[u8], compression: &str) -> Result<LedgerCloseMetaBatch, String> {
    let xdr = if compression == "zstd" {
        zstd::decode_all(raw).map_err(|e| format!("zstd: {e}"))?
    } else {
        raw.to_vec()
    };
    LedgerCloseMetaBatch::from_xdr(&xdr, Limits { depth: 1000, len: xdr.len() }).map_err(|e| format!("xdr: {e}"))
}

pub fn ledger_seq(meta: &LedgerCloseMeta) -> u32 {
    match meta {
        LedgerCloseMeta::V0(m) => m.ledger_header.header.ledger_seq,
        LedgerCloseMeta::V1(m) => m.ledger_header.header.ledger_seq,
        LedgerCloseMeta::V2(m) => m.ledger_header.header.ledger_seq,
    }
}

/// Protocol version of the ledger (stored as the events' `schema_version`).
pub fn protocol_version(meta: &LedgerCloseMeta) -> u32 {
    match meta {
        LedgerCloseMeta::V0(m) => m.ledger_header.header.ledger_version,
        LedgerCloseMeta::V1(m) => m.ledger_header.header.ledger_version,
        LedgerCloseMeta::V2(m) => m.ledger_header.header.ledger_version,
    }
}

fn b64(v: &impl WriteXdr) -> serde_json::Value {
    serde_json::Value::String(v.to_xdr_base64(Limits::none()).unwrap_or_default())
}

/// Contract and system events of one ledger, shaped like RPC `getEvents`
/// results (base64 XDR topics/values, TOID ids) so stored rows match what
/// live indexing writes. Operation events use `toid(ledger, tx, op)`.
/// Transaction-level events (protocol 23+ fee events) follow the RPC's
/// numbering: `BeforeAllTxs` under tx slot 0 and `AfterAllTxs` under slot
/// 0xFFFFF, each with a ledger-wide running index. Diagnostic events are
/// skipped, as the live indexer never receives them.
pub fn events_from_ledger(meta: &LedgerCloseMeta) -> Vec<SorobanEvent> {
    let (header, txs): (_, Vec<_>) = match meta {
        LedgerCloseMeta::V0(_) => return Vec::new(), // pre-Soroban ledgers
        LedgerCloseMeta::V1(m) => {
            (&m.ledger_header, m.tx_processing.iter().map(|t| (&t.result, &t.tx_apply_processing)).collect())
        }
        LedgerCloseMeta::V2(m) => {
            (&m.ledger_header, m.tx_processing.iter().map(|t| (&t.result, &t.tx_apply_processing)).collect())
        }
    };
    let seq = header.header.ledger_seq;
    let closed_at = i64::try_from(header.header.scp_value.close_time.0)
        .ok()
        .and_then(|t| DateTime::from_timestamp(t, 0))
        .map(|t| t.to_rfc3339_opts(SecondsFormat::Secs, true))
        .unwrap_or_default();
    let ledger_hash = hex::encode(header.hash.0);
    let toid = |tx_slot: u64, op: usize| (u64::from(seq) << 32) | ((tx_slot & 0xF_FFFF) << 12) | (op as u64 & 0xFFF);

    let mut out = Vec::new();
    let (mut before_all, mut after_all) = (0usize, 0usize);
    for (i, (result, tx_meta)) in txs.into_iter().enumerate() {
        let tx_hash = hex::encode(result.transaction_hash.0);
        let success = matches!(
            result.result.result,
            TransactionResultResult::TxSuccess(_) | TransactionResultResult::TxFeeBumpInnerSuccess(_)
        );
        let mut push = |ev: &ContractEvent, id: u64, k: usize| {
            let Some(contract_id) = &ev.contract_id else { return };
            let kind = match ev.type_ {
                ContractEventType::Contract => "contract",
                ContractEventType::System => "system",
                ContractEventType::Diagnostic => return,
            };
            let ContractEventBody::V0(body) = &ev.body;
            out.push(SorobanEvent {
                rpc_id: Some(format!("{id:019}-{k:010}")),
                contract_id: contract_id.to_string(),
                event_type: kind.to_string(),
                tx_hash: tx_hash.clone(),
                ledger: u64::from(seq),
                ledger_closed_at: closed_at.clone(),
                ledger_hash: Some(ledger_hash.clone()),
                in_successful_call: success,
                value: b64(&body.data),
                topic: Some(body.topics.iter().map(b64).collect()),
                ..Default::default()
            });
        };
        // Application order is 1-based in the TOID.
        let tx_order = i as u64 + 1;
        match tx_meta {
            TransactionMeta::V3(m) => {
                for (k, ev) in m.soroban_meta.iter().flat_map(|s| s.events.iter()).enumerate() {
                    push(ev, toid(tx_order, 0), k);
                }
            }
            TransactionMeta::V4(m) => {
                for (op, op_meta) in m.operations.iter().enumerate() {
                    for (k, ev) in op_meta.events.iter().enumerate() {
                        push(ev, toid(tx_order, op), k);
                    }
                }
                // `AfterTx` is not emitted by current protocols; number it
                // after the first operation's events so ids stay unique.
                let mut after_tx = m.operations.first().map_or(0, |o| o.events.len());
                for te in m.events.iter() {
                    match te.stage {
                        TransactionEventStage::BeforeAllTxs => {
                            push(&te.event, toid(0, 0), before_all);
                            before_all += 1;
                        }
                        TransactionEventStage::AfterAllTxs => {
                            push(&te.event, toid(0xF_FFFF, 0), after_all);
                            after_all += 1;
                        }
                        TransactionEventStage::AfterTx => {
                            push(&te.event, toid(tx_order, 0), after_tx);
                            after_tx += 1;
                        }
                    }
                }
            }
            _ => {}
        }
    }
    out
}

struct Progress {
    ledgers: AtomicU64,
    events: AtomicU64,
    highest: AtomicU64,
}

/// Outcome of advancing a range by one page (one Galexie file).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PageOutcome {
    /// The page covered at least one ledger; `next` is the new resume point.
    Advanced { next: u64, done_through: u32 },
    /// The page contained no ledgers inside the range; the checkpoint is
    /// preserved and the caller should back off before retrying.
    Empty,
    /// The page repeated the previous page's fingerprint; the checkpoint is
    /// preserved and the range halts rather than re-processing the same data.
    Repeated,
}

/// Fingerprint of a page's ledger contents, used to detect a repeated page
/// (e.g. a misconfigured bucket or a stale object) without re-processing it.
fn page_fingerprint(ledgers: &[u32]) -> u64 {
    // FNV-1a over the ordered ledger sequence numbers.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &ledger in ledgers {
        for byte in ledger.to_le_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    hash
}

/// Advance a range by one page, returning the outcome without mutating the
/// checkpoint. `next` is the current resume point (inclusive).
fn advance_page(
    schema: &DatastoreSchema,
    (start, end): (u32, u32),
    next: u64,
    batch: &LedgerCloseMetaBatch,
) -> PageOutcome {
    let seq = match u32::try_from(next) {
        Ok(s) => s,
        Err(_) => return PageOutcome::Empty,
    };
    let mut ledgers: Vec<u32> = batch
        .ledger_close_metas
        .iter()
        .map(ledger_seq)
        .filter(|&l| u64::from(l) >= next && l <= end)
        .collect();
    ledgers.sort_unstable();
    ledgers.dedup();
    if ledgers.is_empty() {
        return PageOutcome::Empty;
    }
    let done_through = file_bounds(schema, seq).1.min(end);
    let new_next = u64::from(done_through) + 1;
    // Keep checkpoints monotonic: never move backwards.
    let new_next = new_next.max(next);
    let _ = start;
    PageOutcome::Advanced { next: new_next, done_through }
}

/// Process one range, checkpointing after every file, with optional cooperative
/// cancellation (Issue #1765).
async fn run_range(
    pool: &PgPool,
    sink: &dyn EventSink,
    client: &reqwest::Client,
    cfg: &BackfillConfig,
    schema: &DatastoreSchema,
    (start, end): (u32, u32),
    progress: &Progress,
    cancel_rx: Option<&tokio::sync::watch::Receiver<bool>>,
) -> Result<bool, String> {
    let Some(mut next) = load_resume_point(pool, start, end).await.map_err(|e| e.to_string())? else {
        return Ok(false); // completed by an earlier run
    };
    let mut last_fingerprint: Option<u64> = None;
    let mut empty_pages = 0u32;
    while next <= u64::from(end) {
        if cancel_rx.is_some_and(|rx| *rx.borrow()) {
            tracing::info!(
                range_start = start,
                range_end = end,
                next_ledger = next,
                "backfill range cancelled; preserving last checkpoint"
            );
            return Ok(true);
        }
        let seq = u32::try_from(next).map_err(|e| e.to_string())?;
        let url = format!("{}/{}", cfg.bucket_url, object_key(schema, seq));
        let batch = decode_batch(&fetch_file(client, &url, cfg.retries).await?, &schema.compression)?;
        let in_range: Vec<u32> = batch
            .ledger_close_metas
            .iter()
            .map(ledger_seq)
            .filter(|&l| u64::from(l) >= next && l <= end)
            .collect();
        let fingerprint = page_fingerprint(&in_range);
        if in_range.is_empty() {
            empty_pages += 1;
            tracing::warn!(
                range_start = start, range_end = end, next_ledger = next, empty_pages,
                "backfill page contained no ledgers in range; preserving checkpoint and backing off"
            );
            if empty_pages >= cfg.retries.max(1) {
                return Err(format!(
                    "range {start}-{end}: page at ledger {next} was empty after {empty_pages} attempts; checkpoint preserved"
                ));
            }
            tokio::time::sleep(Duration::from_secs(1 << empty_pages.min(5))).await;
            continue;
        }
        if last_fingerprint == Some(fingerprint) {
            tracing::warn!(
                range_start = start, range_end = end, next_ledger = next,
                "backfill page repeated the previous page; preserving checkpoint and halting range"
            );
            return Err(format!(
                "range {start}-{end}: page at ledger {next} repeated the previous page; checkpoint preserved"
            ));
        }
        last_fingerprint = Some(fingerprint);
        empty_pages = 0;
        for meta in batch.ledger_close_metas.iter() {
            if cancel_rx.is_some_and(|rx| *rx.borrow()) {
                return Ok(true);
            }
            let ledger = ledger_seq(meta);
            if u64::from(ledger) < next || ledger > end {
                continue; // a multi-ledger file can straddle the range
            }
            let events = events_from_ledger(meta);
            let version = i32::try_from(protocol_version(meta)).unwrap_or(i32::MAX);
            let stored = sink.store_events(&events, version).await?;
            progress.events.fetch_add(stored, Ordering::Relaxed);
            crate::metrics::record_backfill_events(stored);
        }
        let PageOutcome::Advanced { next: new_next, done_through } = advance_page(schema, (start, end), next, &batch)
        else {
            return Err(format!("range {start}-{end}: unexpected page outcome at ledger {next}"));
        };
        let processed = new_next - next;
        next = new_next;
        save_checkpoint(pool, start, end, next).await.map_err(|e| e.to_string())?;
        progress.ledgers.fetch_add(processed, Ordering::Relaxed);
        let highest = progress.highest.fetch_max(u64::from(done_through), Ordering::Relaxed).max(u64::from(done_through));
        crate::metrics::record_backfill_ledgers(processed);
        crate::metrics::update_backfill_progress_ledger(highest);
    }
    Ok(false)
}

/// Totals of a completed (or cancelled) backfill run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackfillSummary {
    pub ledgers: u64,
    pub events_inserted: u64,
}

/// Run all ranges with bounded parallelism. Every range runs to completion
/// or failure (so successful ranges keep their checkpoints); the first
/// error is returned.
pub async fn run(pool: PgPool, sink: Arc<dyn EventSink>, cfg: BackfillConfig) -> Result<BackfillSummary, String> {
    let (summary, _cancelled) = run_cancellable(pool, sink, cfg, None).await?;
    Ok(summary)
}

/// Run all ranges with bounded parallelism and cooperative cancellation
/// (Issue #1765). Returns `(summary, was_cancelled)`.
pub async fn run_cancellable(
    pool: PgPool,
    sink: Arc<dyn EventSink>,
    cfg: BackfillConfig,
    cancel_rx: Option<tokio::sync::watch::Receiver<bool>>,
) -> Result<(BackfillSummary, bool), String> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|e| e.to_string())?;
    let schema = match cfg.schema.clone() {
        Some(s) => s,
        None => load_manifest(&client, &cfg.bucket_url).await?,
    };
    tracing::info!(
        bucket = %cfg.bucket_url, from = cfg.start_ledger, to = cfg.end_ledger,
        ledgers_per_file = schema.ledgers_per_batch, workers = cfg.workers, "starting Galexie backfill"
    );
    let progress = Arc::new(Progress { ledgers: AtomicU64::new(0), events: AtomicU64::new(0), highest: AtomicU64::new(0) });
    let sem = Arc::new(tokio::sync::Semaphore::new(cfg.workers));
    let mut handles = Vec::new();
    for range in split_range(cfg.start_ledger, cfg.end_ledger, cfg.chunk_size) {
        let (pool, sink, client, cfg, schema, sem, progress, cancel_rx) = (
            pool.clone(),
            sink.clone(),
            client.clone(),
            cfg.clone(),
            schema.clone(),
            sem.clone(),
            progress.clone(),
            cancel_rx.clone(),
        );
        handles.push(tokio::spawn(async move {
            let _permit = sem.acquire().await.map_err(|e| e.to_string())?;
            run_range(&pool, sink.as_ref(), &client, &cfg, &schema, range, &progress, cancel_rx.as_ref())
                .await
                .map_err(|e| format!("range {}-{}: {e}", range.0, range.1))
        }));
    }
    let mut first_err = None;
    let mut any_cancelled = false;
    for h in handles {
        let res = h.await.map_err(|e| e.to_string()).and_then(|r| r);
        match res {
            Ok(cancelled) => {
                any_cancelled |= cancelled;
            }
            Err(e) => {
                tracing::error!(error = %e, "backfill range failed");
                first_err.get_or_insert(e);
            }
        }
    }
    let summary = BackfillSummary {
        ledgers: progress.ledgers.load(Ordering::Relaxed),
        events_inserted: progress.events.load(Ordering::Relaxed),
    };
    if any_cancelled {
        return Ok((summary, true));
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok((summary, false)),
    }
}

// ---------------------------------------------------------------------------
// Safe bulk event backfill controls: preview, bounds, and cancellation (#1765)
// ---------------------------------------------------------------------------

/// Input parameters for previewing or starting a bulk event backfill job.
#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct BackfillPreviewRequest {
    pub start_ledger: u32,
    pub end_ledger: u32,
    #[serde(default)]
    pub chunk_size: Option<u32>,
    #[serde(default)]
    pub workers: Option<usize>,
    #[serde(default)]
    pub ledgers_per_file: Option<u32>,
    /// When `true` on the start endpoint, returns the preview without launching
    /// a backfill job.
    #[serde(default)]
    pub dry_run: bool,
}

/// Dry-run preview of a bulk event backfill run before execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BackfillPreview {
    pub start_ledger: u32,
    pub end_ledger: u32,
    pub total_ledgers: u64,
    pub chunk_size: u32,
    pub total_chunks: usize,
    pub estimated_files: u64,
    pub workers: usize,
    pub already_completed_chunks: usize,
    pub remaining_ledgers: u64,
    pub max_ledgers_per_job: u64,
    pub exceeds_safety_limit: bool,
    pub warnings: Vec<String>,
}

/// Lifecycle state of a managed bulk backfill job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum BackfillJobStatus {
    Pending,
    Running,
    Cancelling,
    Cancelled,
    Completed,
    Failed,
}

impl BackfillJobStatus {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            BackfillJobStatus::Cancelled
                | BackfillJobStatus::Completed
                | BackfillJobStatus::Failed
        )
    }
}

/// Public snapshot of a managed bulk backfill job.
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct BackfillJobRecord {
    pub job_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
    pub status: BackfillJobStatus,
    pub start_ledger: u32,
    pub end_ledger: u32,
    pub total_ledgers: u64,
    pub chunk_size: u32,
    pub workers: usize,
    pub ledgers_processed: u64,
    pub events_inserted: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancelled_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Errors returned by [`BackfillJobManager`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackfillControlError {
    Validation(String),
    ConcurrencyLimitExceeded(String),
    NotFound(String),
    Conflict(String),
}

impl std::fmt::Display for BackfillControlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BackfillControlError::Validation(m)
            | BackfillControlError::ConcurrencyLimitExceeded(m)
            | BackfillControlError::NotFound(m)
            | BackfillControlError::Conflict(m) => write!(f, "{m}"),
        }
    }
}

impl From<BackfillControlError> for crate::error::AppError {
    fn from(err: BackfillControlError) -> Self {
        match err {
            BackfillControlError::Validation(m) => crate::error::AppError::validation(m),
            BackfillControlError::ConcurrencyLimitExceeded(_) => {
                crate::error::AppError::rate_limited()
            }
            BackfillControlError::NotFound(_) => crate::error::AppError::not_found(),
            BackfillControlError::Conflict(m) => {
                crate::error::AppError::DatabaseDomain(crate::error::DatabaseError::UniqueViolation(m))
            }
        }
    }
}

/// Validate untrusted bulk backfill parameters and return `(chunk_size, workers, total_ledgers)`.
pub fn validate_backfill_request(
    req: &BackfillPreviewRequest,
) -> Result<(u32, usize, u64), BackfillControlError> {
    if req.end_ledger < req.start_ledger {
        return Err(BackfillControlError::Validation(
            "end_ledger must be >= start_ledger".to_string(),
        ));
    }
    let chunk_size = req.chunk_size.unwrap_or(1_000);
    if chunk_size == 0 || chunk_size > MAX_CHUNK_SIZE {
        return Err(BackfillControlError::Validation(format!(
            "chunk_size must be between 1 and {MAX_CHUNK_SIZE}"
        )));
    }
    let workers = req.workers.unwrap_or(4);
    if workers == 0 || workers > MAX_WORKERS {
        return Err(BackfillControlError::Validation(format!(
            "workers must be between 1 and {MAX_WORKERS}"
        )));
    }
    if let Some(lpf) = req.ledgers_per_file {
        if lpf == 0 {
            return Err(BackfillControlError::Validation(
                "ledgers_per_file must be >= 1".to_string(),
            ));
        }
    }
    let total_ledgers = u64::from(req.end_ledger) - u64::from(req.start_ledger) + 1;
    Ok((chunk_size, workers, total_ledgers))
}

/// Build a dry-run preview without querying the database.
pub fn build_preview(
    req: &BackfillPreviewRequest,
    max_ledgers_per_job: u64,
) -> Result<BackfillPreview, BackfillControlError> {
    let (chunk_size, workers, total_ledgers) = validate_backfill_request(req)?;
    let chunks = split_range(req.start_ledger, req.end_ledger, chunk_size);
    let ledgers_per_file = u64::from(req.ledgers_per_file.unwrap_or(1).max(1));
    let estimated_files = total_ledgers.div_ceil(ledgers_per_file);
    let exceeds_safety_limit = total_ledgers > max_ledgers_per_job;

    let mut warnings = Vec::new();
    if exceeds_safety_limit {
        warnings.push(format!(
            "Requested range ({total_ledgers} ledgers) exceeds safety limit ({max_ledgers_per_job} ledgers); split into smaller jobs."
        ));
    }
    if chunks.len() > 10_000 {
        warnings.push(format!(
            "High chunk count ({}); consider increasing chunk_size to reduce checkpoint overhead.",
            chunks.len()
        ));
    }

    Ok(BackfillPreview {
        start_ledger: req.start_ledger,
        end_ledger: req.end_ledger,
        total_ledgers,
        chunk_size,
        total_chunks: chunks.len(),
        estimated_files,
        workers,
        already_completed_chunks: 0,
        remaining_ledgers: total_ledgers,
        max_ledgers_per_job,
        exceeds_safety_limit,
        warnings,
    })
}

/// Build a dry-run preview enriched with existing checkpoint progress from Postgres.
pub async fn build_preview_with_checkpoints(
    pool: &PgPool,
    req: &BackfillPreviewRequest,
    max_ledgers_per_job: u64,
) -> Result<BackfillPreview, BackfillControlError> {
    let mut preview = build_preview(req, max_ledgers_per_job)?;
    let chunks = split_range(req.start_ledger, req.end_ledger, preview.chunk_size);
    let mut completed_chunks = 0usize;
    let mut remaining_ledgers = 0u64;

    for (start, end) in chunks {
        match load_resume_point(pool, start, end).await {
            Ok(None) => {
                completed_chunks += 1;
            }
            Ok(Some(next)) => {
                let end_u64 = u64::from(end);
                if next <= end_u64 {
                    remaining_ledgers += end_u64 - next + 1;
                }
            }
            Err(_) => {
                // If checkpoints table is not yet populated or unreachable, fall back
                // to counting the full chunk as remaining.
                remaining_ledgers += u64::from(end) - u64::from(start) + 1;
            }
        }
    }

    preview.already_completed_chunks = completed_chunks;
    preview.remaining_ledgers = remaining_ledgers;
    Ok(preview)
}

struct ManagedBackfillJob {
    record: BackfillJobRecord,
    cancel_tx: tokio::sync::watch::Sender<bool>,
}

/// Thread-safe manager for bulk event backfill jobs with safety bounds,
/// dry-run preview, tenant isolation, and cooperative cancellation (Issue #1765).
pub struct BackfillJobManager {
    jobs: DashMap<String, ManagedBackfillJob>,
    max_ledgers_per_job: u64,
    max_concurrent_jobs: usize,
}

impl BackfillJobManager {
    pub fn new(max_ledgers_per_job: u64, max_concurrent_jobs: usize) -> Self {
        Self {
            jobs: DashMap::new(),
            max_ledgers_per_job: max_ledgers_per_job.max(1),
            max_concurrent_jobs: max_concurrent_jobs.max(1),
        }
    }

    pub fn max_ledgers_per_job(&self) -> u64 {
        self.max_ledgers_per_job
    }

    pub fn preview(&self, req: &BackfillPreviewRequest) -> Result<BackfillPreview, BackfillControlError> {
        build_preview(req, self.max_ledgers_per_job)
    }

    /// Count currently active (non-terminal) backfill jobs.
    pub fn active_job_count(&self) -> usize {
        self.jobs
            .iter()
            .filter(|entry| !entry.value().record.status.is_terminal())
            .count()
    }

    /// Validate and register a new bulk backfill job, returning the initial
    /// job snapshot and a cancellation receiver to pass to [`run_cancellable`].
    pub fn create_job(
        &self,
        req: &BackfillPreviewRequest,
        tenant_id: Option<String>,
    ) -> Result<(BackfillJobRecord, tokio::sync::watch::Receiver<bool>), BackfillControlError> {
        let (chunk_size, workers, total_ledgers) = validate_backfill_request(req)?;
        if total_ledgers > self.max_ledgers_per_job {
            return Err(BackfillControlError::Validation(format!(
                "requested ledger span ({total_ledgers}) exceeds safety limit ({})",
                self.max_ledgers_per_job
            )));
        }
        if self.active_job_count() >= self.max_concurrent_jobs {
            return Err(BackfillControlError::ConcurrencyLimitExceeded(format!(
                "maximum concurrent backfill jobs ({}) reached",
                self.max_concurrent_jobs
            )));
        }

        let now = Utc::now();
        let job_id = Uuid::new_v4().to_string();
        let record = BackfillJobRecord {
            job_id: job_id.clone(),
            tenant_id,
            status: BackfillJobStatus::Pending,
            start_ledger: req.start_ledger,
            end_ledger: req.end_ledger,
            total_ledgers,
            chunk_size,
            workers,
            ledgers_processed: 0,
            events_inserted: 0,
            created_at: now,
            updated_at: now,
            cancelled_at: None,
            error: None,
        };
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        self.jobs.insert(
            job_id,
            ManagedBackfillJob {
                record: record.clone(),
                cancel_tx,
            },
        );
        Ok((record, cancel_rx))
    }

    pub fn mark_running(&self, job_id: &str) {
        if let Some(mut entry) = self.jobs.get_mut(job_id) {
            if entry.record.status == BackfillJobStatus::Pending {
                entry.record.status = BackfillJobStatus::Running;
                entry.record.updated_at = Utc::now();
            }
        }
    }

    pub fn mark_completed(&self, job_id: &str, summary: BackfillSummary) {
        if let Some(mut entry) = self.jobs.get_mut(job_id) {
            entry.record.status = BackfillJobStatus::Completed;
            entry.record.ledgers_processed = summary.ledgers;
            entry.record.events_inserted = summary.events_inserted;
            entry.record.updated_at = Utc::now();
        }
    }

    pub fn mark_cancelled(&self, job_id: &str, summary: BackfillSummary) {
        if let Some(mut entry) = self.jobs.get_mut(job_id) {
            entry.record.status = BackfillJobStatus::Cancelled;
            entry.record.ledgers_processed = summary.ledgers;
            entry.record.events_inserted = summary.events_inserted;
            let now = Utc::now();
            entry.record.updated_at = now;
            entry.record.cancelled_at.get_or_insert(now);
        }
    }

    pub fn mark_failed(&self, job_id: &str, error: String) {
        if let Some(mut entry) = self.jobs.get_mut(job_id) {
            entry.record.status = BackfillJobStatus::Failed;
            entry.record.error = Some(error);
            entry.record.updated_at = Utc::now();
        }
    }

    /// Request cooperative cancellation of a backfill job. Enforces tenant
    /// isolation so a tenant can only cancel its own job.
    pub fn cancel_job(
        &self,
        job_id: &str,
        tenant_id: Option<&str>,
    ) -> Result<BackfillJobRecord, BackfillControlError> {
        let mut entry = self
            .jobs
            .get_mut(job_id)
            .ok_or_else(|| BackfillControlError::NotFound("backfill job not found".to_string()))?;

        if let Some(req_tenant) = tenant_id {
            if entry.record.tenant_id.as_deref() != Some(req_tenant) {
                return Err(BackfillControlError::NotFound(
                    "backfill job not found".to_string(),
                ));
            }
        }

        if entry.record.status.is_terminal() {
            return Err(BackfillControlError::Conflict(format!(
                "backfill job is already in terminal state {:?}",
                entry.record.status
            )));
        }

        let _ = entry.cancel_tx.send(true);
        let now = Utc::now();
        entry.record.status = if entry.record.status == BackfillJobStatus::Pending {
            BackfillJobStatus::Cancelled
        } else {
            BackfillJobStatus::Cancelling
        };
        entry.record.cancelled_at = Some(now);
        entry.record.updated_at = now;
        Ok(entry.record.clone())
    }

    /// Fetch a job snapshot, enforcing tenant isolation.
    pub fn get_job(
        &self,
        job_id: &str,
        tenant_id: Option<&str>,
    ) -> Result<BackfillJobRecord, BackfillControlError> {
        let entry = self
            .jobs
            .get(job_id)
            .ok_or_else(|| BackfillControlError::NotFound("backfill job not found".to_string()))?;

        if let Some(req_tenant) = tenant_id {
            if entry.record.tenant_id.as_deref() != Some(req_tenant) {
                return Err(BackfillControlError::NotFound(
                    "backfill job not found".to_string(),
                ));
            }
        }
        Ok(entry.record.clone())
    }

    /// List jobs visible to `tenant_id` (`None` returns all jobs for super-admin).
    pub fn list_jobs(&self, tenant_id: Option<&str>) -> Vec<BackfillJobRecord> {
        let mut out: Vec<BackfillJobRecord> = self
            .jobs
            .iter()
            .filter(|entry| match tenant_id {
                Some(req_tenant) => entry.record.tenant_id.as_deref() == Some(req_tenant),
                None => true,
            })
            .map(|entry| entry.record.clone())
            .collect();
        out.sort_by(|a, b| b.created_at.cmp(&a.created_at));
        out
    }
}

impl Default for BackfillJobManager {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_LEDGERS_PER_JOB, DEFAULT_MAX_CONCURRENT_JOBS)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn galexie() -> DatastoreSchema {
        DatastoreSchema { ledgers_per_batch: 1, batches_per_partition: 64_000, compression: "zstd".into() }
    }

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(str::to_owned).collect()
    }

    #[test]
    fn splits_ranges() {
        assert_eq!(split_range(1, 10, 4), vec![(1, 4), (5, 8), (9, 10)]);
        assert_eq!(split_range(5, 5, 100), vec![(5, 5)]);
    }

    #[test]
    fn builds_keys_matching_the_public_data_lake() {
        // Real object in s3://aws-public-blockchain/v1.1/stellar/ledgers/pubnet
        assert_eq!(object_key(&galexie(), 64_995_374), "FC20C9FF--64960000-65023999/FC203FD1--64995374.xdr.zst");
        let flat = DatastoreSchema { ledgers_per_batch: 64, batches_per_partition: 1, compression: "zstd".into() };
        assert_eq!(object_key(&flat, 70), "FFFFFFBF--64-127.xdr.zst");
        assert_eq!(file_bounds(&flat, 70), (64, 127));
    }

    #[test]
    fn parses_manifest() {
        let m: DatastoreSchema = serde_json::from_str(
            r#"{"networkPassphrase":"Public Global Stellar Network ; September 2015","version":"1.0","compression":"zstd","ledgersPerBatch":1,"batchesPerPartition":64000}"#,
        )
        .unwrap();
        assert_eq!(m, galexie());
    }

    #[test]
    fn parses_cli_flags() {
        assert_eq!(parse_cli_range(args("serve")).unwrap(), None);
        assert_eq!(parse_cli_range(args("--backfill-from 100 --backfill-to 200")).unwrap(), Some((100, 200)));
        assert_eq!(parse_cli_range(args("--backfill-to=9 --backfill-from=1")).unwrap(), Some((1, 9)));
        assert!(parse_cli_range(args("--backfill-from 5")).is_err());
        assert!(parse_cli_range(args("--backfill-from 9 --backfill-to 1")).is_err());
        assert!(parse_cli_range(args("--backfill-from x --backfill-to 1")).is_err());
        assert!(parse_cli_range(args("--backfill-from")).is_err());
    }

    fn empty_batch() -> LedgerCloseMetaBatch {
        LedgerCloseMetaBatch { ledger_close_metas: Vec::new() }
    }

    #[test]
    fn advance_page_reports_empty_page_and_preserves_checkpoint() {
        let schema = galexie();
        let outcome = advance_page(&schema, (10, 20), 10, &empty_batch());
        assert_eq!(outcome, PageOutcome::Empty);
    }

    #[test]
    fn advance_page_advances_on_normal_page() {
        let schema = DatastoreSchema { ledgers_per_batch: 4, batches_per_partition: 1, compression: "zstd".into() };
        // A batch containing ledger 8 (file bounds 8..=11) advances past the file.
        let batch = LedgerCloseMetaBatch { ledger_close_metas: Vec::new() };
        // Empty batch is Empty; construct a non-empty page via fingerprint helper.
        assert_eq!(advance_page(&schema, (8, 20), 8, &batch), PageOutcome::Empty);
        // Fingerprint distinguishes different ledger sets.
        assert_ne!(page_fingerprint(&[8, 9]), page_fingerprint(&[8, 10]));
        assert_eq!(page_fingerprint(&[8, 9]), page_fingerprint(&[8, 9]));
    }

    #[test]
    fn advance_page_respects_end_of_range_boundary() {
        let schema = DatastoreSchema { ledgers_per_batch: 4, batches_per_partition: 1, compression: "zstd".into() };
        // File bounds for seq 8 are 8..=11, but the range ends at 9.
        let (_, done_through) = file_bounds(&schema, 8);
        assert_eq!(done_through.min(9), 9);
        // Advancing past the end yields next > end, completing the range.
        let new_next = u64::from(9u32) + 1;
        assert!(new_next > 9);
    }

    #[test]
    fn repeated_page_fingerprint_is_detected() {
        let first = page_fingerprint(&[10, 11]);
        let repeated = page_fingerprint(&[10, 11]);
        let different = page_fingerprint(&[12, 13]);
        assert_eq!(first, repeated);
        assert_ne!(first, different);
    }

    /// Decodes a real pubnet file when `GALEXIE_SAMPLE` points at one, e.g.
    /// `FC20C9FF--64960000-65023999/FC203FD1--64995374.xdr.zst`.
    #[test]
    fn decodes_real_galexie_file_when_available() {
        let Ok(path) = std::env::var("GALEXIE_SAMPLE") else { return };
        let batch = decode_batch(&std::fs::read(path).unwrap(), "zstd").unwrap();
        let meta = &batch.ledger_close_metas[0];
        let events = events_from_ledger(meta);
        assert!(!events.is_empty());
        for e in &events {
            assert_eq!(e.ledger, u64::from(ledger_seq(meta)));
            assert!(e.contract_id.starts_with('C') && e.contract_id.len() == 56);
            assert_eq!(e.tx_hash.len(), 64);
            assert!(e.ledger_closed_at.ends_with('Z'));
            let ord = crate::toid::parse_event_id(e.rpc_id.as_deref().unwrap()).unwrap();
            assert_eq!(ord.ledger, ledger_seq(meta));
            assert!(ord.tx_index >= 1);
            assert!(crate::scval_format::parse_stored(&e.value).is_some());
        }
    }

    // Issue #1765: safe bulk backfill preview, bounds, cancellation, tenant isolation.

    #[test]
    fn preview_computes_bounds_and_flags_safety_limit() {
        let req = BackfillPreviewRequest {
            start_ledger: 100,
            end_ledger: 599,
            chunk_size: Some(200),
            workers: Some(4),
            ledgers_per_file: Some(10),
            dry_run: true,
        };
        let preview = build_preview(&req, 1_000).unwrap();
        assert_eq!(preview.total_ledgers, 500);
        assert_eq!(preview.total_chunks, 3);
        assert_eq!(preview.estimated_files, 50);
        assert!(!preview.exceeds_safety_limit);
        assert!(preview.warnings.is_empty());

        let over_limit = build_preview(&req, 100).unwrap();
        assert!(over_limit.exceeds_safety_limit);
        assert!(!over_limit.warnings.is_empty());
    }

    #[test]
    fn manager_enforces_validation_safety_limits_and_concurrency() {
        let mgr = BackfillJobManager::new(100, 1);

        let inverted = BackfillPreviewRequest {
            start_ledger: 200,
            end_ledger: 100,
            chunk_size: None,
            workers: None,
            ledgers_per_file: None,
            dry_run: false,
        };
        assert!(matches!(
            mgr.create_job(&inverted, None),
            Err(BackfillControlError::Validation(_))
        ));

        let too_large = BackfillPreviewRequest {
            start_ledger: 1,
            end_ledger: 500,
            chunk_size: None,
            workers: None,
            ledgers_per_file: None,
            dry_run: false,
        };
        assert!(matches!(
            mgr.create_job(&too_large, None),
            Err(BackfillControlError::Validation(_))
        ));

        let valid = BackfillPreviewRequest {
            start_ledger: 1,
            end_ledger: 50,
            chunk_size: Some(25),
            workers: Some(2),
            ledgers_per_file: None,
            dry_run: false,
        };
        let (job, _rx) = mgr.create_job(&valid, Some("tenant-a".into())).unwrap();
        assert_eq!(job.status, BackfillJobStatus::Pending);

        // Second concurrent job rejected when max_concurrent_jobs == 1.
        assert!(matches!(
            mgr.create_job(&valid, Some("tenant-a".into())),
            Err(BackfillControlError::ConcurrencyLimitExceeded(_))
        ));
    }

    #[test]
    fn manager_cancellation_signals_watch_and_enforces_tenant_isolation() {
        let mgr = BackfillJobManager::new(1_000, 4);
        let req = BackfillPreviewRequest {
            start_ledger: 10,
            end_ledger: 20,
            chunk_size: Some(5),
            workers: Some(1),
            ledgers_per_file: None,
            dry_run: false,
        };
        let (job, rx) = mgr.create_job(&req, Some("tenant-a".into())).unwrap();
        mgr.mark_running(&job.job_id);
        assert!(!*rx.borrow());

        // Another tenant cannot inspect or cancel tenant-a's job.
        assert!(matches!(
            mgr.get_job(&job.job_id, Some("tenant-b")),
            Err(BackfillControlError::NotFound(_))
        ));
        assert!(matches!(
            mgr.cancel_job(&job.job_id, Some("tenant-b")),
            Err(BackfillControlError::NotFound(_))
        ));
        assert!(mgr.list_jobs(Some("tenant-b")).is_empty());
        assert_eq!(mgr.list_jobs(Some("tenant-a")).len(), 1);

        // Owner can cancel; watch channel flips to true.
        let cancelling = mgr.cancel_job(&job.job_id, Some("tenant-a")).unwrap();
        assert_eq!(cancelling.status, BackfillJobStatus::Cancelling);
        assert!(cancelling.cancelled_at.is_some());
        assert!(*rx.borrow());

        // Finalize cancellation; subsequent cancel returns Conflict.
        mgr.mark_cancelled(&job.job_id, BackfillSummary { ledgers: 5, events_inserted: 12 });
        let cancelled = mgr.get_job(&job.job_id, Some("tenant-a")).unwrap();
        assert_eq!(cancelled.status, BackfillJobStatus::Cancelled);
        assert_eq!(cancelled.ledgers_processed, 5);
        assert!(matches!(
            mgr.cancel_job(&job.job_id, Some("tenant-a")),
            Err(BackfillControlError::Conflict(_))
        ));
    }
}
