//! Contract labels and metadata registry (#1066, #1781, #1782).
//!
//! Contract IDs (`C...` 56-char strkeys) are meaningless to humans on their
//! own. This module lets operators attach a human-readable label (name,
//! project, source repo, tags, verified flag) to a contract id so that the
//! API, dashboard and notification templates can show something friendlier
//! than a raw strkey.
//!
//! # Optimistic concurrency & revision tracking (#1781)
//!
//! Every metadata record carries a monotonically increasing `revision`
//! (starting at `1`) and an `etag` (`"<contract_id>:<revision>"`). Callers
//! updating metadata may supply `expected_revision` in the JSON body or an
//! `If-Match` HTTP header; if the stored revision has advanced concurrently,
//! the write is rejected with a predictable `409 Conflict` error instead of
//! silently overwriting the newer state.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;

fn default_revision() -> i64 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow, utoipa::ToSchema)]
pub struct ContractMetadata {
    pub contract_id: String,
    pub name: String,
    pub description: Option<String>,
    pub project_url: Option<String>,
    pub source_repo: Option<String>,
    pub tags: Vec<String>,
    pub verified: bool,
    /// Monotonically increasing revision number for optimistic concurrency (#1781).
    #[serde(default = "default_revision")]
    #[sqlx(default)]
    pub revision: i64,
    /// Network scope for this contract metadata record (#1782).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[sqlx(default)]
    pub network: Option<String>,
    /// Strong ETag formatted as `"<contract_id>:<revision>"` for `If-Match` checks (#1781).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[sqlx(skip)]
    pub etag: Option<String>,
}

impl ContractMetadata {
    /// Compute the canonical strong ETag for this metadata revision.
    pub fn compute_etag(&self) -> String {
        let rev = if self.revision <= 0 { 1 } else { self.revision };
        format!("\"{}:{}\"", self.contract_id, rev)
    }

    /// Populate `revision` (clamped to >= 1) and `etag` consistently before returning to API clients.
    pub fn with_revision_metadata(mut self, network: Option<String>) -> Self {
        if self.revision <= 0 {
            self.revision = 1;
        }
        if self.network.is_none() {
            self.network = network;
        }
        self.etag = Some(self.compute_etag());
        self
    }
}

#[derive(Debug, Clone, Deserialize, utoipa::ToSchema)]
pub struct UpsertContractMetadata {
    pub name: String,
    pub description: Option<String>,
    pub project_url: Option<String>,
    pub source_repo: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub verified: bool,
    /// Optional optimistic concurrency guard (#1781).
    /// - `None`: unconditional upsert (backward-compatible default).
    /// - `Some(0)`: create-only; fails with `409 Conflict` if metadata already exists.
    /// - `Some(n)` (`n >= 1`): update only if current stored revision equals `n`.
    #[serde(default)]
    pub expected_revision: Option<i64>,
    /// Optional network identifier; defaults to the server's active Stellar network (#1782).
    #[serde(default)]
    pub network: Option<String>,
}

/// Historical snapshot of a contract metadata revision (#1781).
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow, utoipa::ToSchema)]
pub struct MetadataRevisionEntry {
    pub contract_id: String,
    pub network: String,
    pub revision: i64,
    pub name: String,
    pub description: Option<String>,
    pub project_url: Option<String>,
    pub source_repo: Option<String>,
    pub tags: Vec<String>,
    pub verified: bool,
    pub updated_at: DateTime<Utc>,
}

/// Details of an optimistic concurrency conflict on contract metadata (#1781).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
pub struct MetadataConflict {
    pub contract_id: String,
    pub expected_revision: i64,
    /// Current stored revision, or `None` if no metadata row exists yet.
    pub current_revision: Option<i64>,
}

impl std::fmt::Display for MetadataConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.current_revision {
            Some(current) => write!(
                f,
                "contract metadata revision conflict for {}: expected revision {}, current revision {}",
                self.contract_id, self.expected_revision, current
            ),
            None => write!(
                f,
                "contract metadata revision conflict for {}: expected revision {}, but no metadata exists",
                self.contract_id, self.expected_revision
            ),
        }
    }
}

/// Errors returned by revision-checked metadata writes.
#[derive(Debug)]
pub enum MetadataUpsertError {
    Conflict(MetadataConflict),
    Validation(String),
    Database(sqlx::Error),
}

impl From<sqlx::Error> for MetadataUpsertError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}

impl From<MetadataUpsertError> for crate::error::AppError {
    fn from(err: MetadataUpsertError) -> Self {
        match err {
            MetadataUpsertError::Conflict(c) => crate::error::AppError::DatabaseDomain(
                crate::error::DatabaseError::UniqueViolation(c.to_string()),
            ),
            MetadataUpsertError::Validation(msg) => crate::error::AppError::Validation(msg),
            MetadataUpsertError::Database(e) => crate::error::AppError::Database(e),
        }
    }
}

/// Validate an untrusted `expected_revision` value.
/// `Some(0)` means create-only; `Some(n >= 1)` means update revision `n`.
/// Negative values or `i64::MAX` (which would overflow on increment) are rejected.
pub fn validate_expected_revision(expected: Option<i64>) -> Result<Option<i64>, String> {
    match expected {
        None => Ok(None),
        Some(n) if n < 0 => Err("expected_revision must be non-negative".to_string()),
        Some(i64::MAX) => Err("expected_revision exceeds maximum supported revision".to_string()),
        Some(n) => Ok(Some(n)),
    }
}

/// Parse an untrusted HTTP `If-Match` header into an expected metadata revision.
///
/// Accepts:
/// - `"3"` or `W/"3"` or `3`
/// - `"<contract_id>:3"` or `"<network>:<contract_id>:3"`
///
/// Rejects wildcards (`*`), multiple comma-separated tags, negative numbers,
/// and malformed values without echoing raw untrusted header content.
pub fn parse_if_match_revision(header: Option<&str>) -> Result<Option<i64>, String> {
    let Some(raw) = header else { return Ok(None) };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > 160 || trimmed == "*" || trimmed.contains(',') {
        return Err("invalid If-Match header: expected a single revision ETag".to_string());
    }
    let unweak = trimmed.strip_prefix("W/").unwrap_or(trimmed).trim();
    let inner = unweak
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(unweak);
    let rev_part = inner.rsplit(':').next().unwrap_or(inner);
    let rev = rev_part
        .parse::<i64>()
        .map_err(|_| "invalid If-Match header: revision must be an integer".to_string())?;
    validate_expected_revision(Some(rev))
}

/// Reconcile `expected_revision` from the JSON body and the `If-Match` header.
/// If both are supplied and disagree, returns a validation error.
pub fn resolve_expected_revision(
    body_expected: Option<i64>,
    if_match: Option<&str>,
) -> Result<Option<i64>, String> {
    let body_rev = validate_expected_revision(body_expected)?;
    let header_rev = parse_if_match_revision(if_match)?;
    match (body_rev, header_rev) {
        (Some(b), Some(h)) if b != h => Err(
            "expected_revision in request body disagrees with If-Match header".to_string(),
        ),
        (Some(b), _) => Ok(Some(b)),
        (None, Some(h)) => Ok(Some(h)),
        (None, None) => Ok(None),
    }
}

/// Pure optimistic concurrency check that computes the next revision number
/// or returns a [`MetadataConflict`].
pub fn check_optimistic_concurrency(
    contract_id: &str,
    current_revision: Option<i64>,
    expected_revision: Option<i64>,
) -> Result<i64, MetadataConflict> {
    match (current_revision, expected_revision) {
        // Unconditional create or update (backward-compatible default)
        (None, None) => Ok(1),
        (Some(cur), None) => Ok(cur.saturating_add(1)),
        // Create-only guard (`expected_revision == 0`)
        (None, Some(0)) => Ok(1),
        (Some(cur), Some(0)) => Err(MetadataConflict {
            contract_id: contract_id.to_string(),
            expected_revision: 0,
            current_revision: Some(cur),
        }),
        // Update guard (`expected_revision >= 1`)
        (Some(cur), Some(exp)) if cur == exp => Ok(cur.saturating_add(1)),
        (cur, Some(exp)) => Err(MetadataConflict {
            contract_id: contract_id.to_string(),
            expected_revision: exp,
            current_revision: cur,
        }),
    }
}

/// Fetch a single contract's metadata, if any label has been registered.
pub async fn get_contract_metadata(
    pool: &PgPool,
    contract_id: &str,
) -> sqlx::Result<Option<ContractMetadata>> {
    let row = sqlx::query_as::<_, ContractMetadata>(
        "SELECT contract_id, name, description, project_url, source_repo, tags, verified,
                COALESCE(revision, 1) AS revision, network
         FROM contract_metadata
         WHERE contract_id = $1",
    )
    .bind(contract_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|m| m.with_revision_metadata(None)))
}

/// Batch fetch metadata for a set of contract ids, e.g. for enriching a page
/// of event responses without one query per row.
pub async fn get_contract_metadata_batch(
    pool: &PgPool,
    contract_ids: &[String],
) -> sqlx::Result<Vec<ContractMetadata>> {
    if contract_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query_as::<_, ContractMetadata>(
        "SELECT contract_id, name, description, project_url, source_repo, tags, verified,
                COALESCE(revision, 1) AS revision, network
         FROM contract_metadata
         WHERE contract_id = ANY($1)",
    )
    .bind(contract_ids)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|m| m.with_revision_metadata(None)).collect())
}

/// Fetch historical revisions for a contract's metadata, newest first (#1781).
pub async fn get_contract_metadata_revisions(
    pool: &PgPool,
    contract_id: &str,
    limit: i64,
) -> sqlx::Result<Vec<MetadataRevisionEntry>> {
    let bounded_limit = limit.clamp(1, 100);
    sqlx::query_as::<_, MetadataRevisionEntry>(
        "SELECT contract_id, network, revision, name, description, project_url,
                source_repo, tags, verified, updated_at
         FROM contract_metadata_revisions
         WHERE contract_id = $1
         ORDER BY revision DESC
         LIMIT $2",
    )
    .bind(contract_id)
    .bind(bounded_limit)
    .fetch_all(pool)
    .await
}

async fn record_metadata_revision_snapshot(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    meta: &ContractMetadata,
    network: &str,
) {
    let _ = sqlx::query(
        "INSERT INTO contract_metadata_revisions
            (contract_id, network, revision, name, description, project_url, source_repo, tags, verified, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
         ON CONFLICT (contract_id, network, revision) DO NOTHING",
    )
    .bind(&meta.contract_id)
    .bind(network)
    .bind(meta.revision)
    .bind(&meta.name)
    .bind(&meta.description)
    .bind(&meta.project_url)
    .bind(&meta.source_repo)
    .bind(&meta.tags)
    .bind(meta.verified)
    .execute(&mut **tx)
    .await;
}

/// Create or update a contract's label with optional optimistic concurrency
/// checking (#1781) and network-scoped identity (#1782).
pub async fn upsert_contract_metadata_checked(
    pool: &PgPool,
    contract_id: &str,
    input: UpsertContractMetadata,
    expected_revision: Option<i64>,
    network: &str,
) -> Result<ContractMetadata, MetadataUpsertError> {
    let expected = validate_expected_revision(expected_revision)
        .map_err(MetadataUpsertError::Validation)?;

    let mut tx = pool.begin().await?;

    let saved = match expected {
        None => {
            sqlx::query_as::<_, ContractMetadata>(
                "INSERT INTO contract_metadata
                    (contract_id, name, description, project_url, source_repo, tags, verified, revision, network, updated_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, NOW())
                 ON CONFLICT (contract_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    description = EXCLUDED.description,
                    project_url = EXCLUDED.project_url,
                    source_repo = EXCLUDED.source_repo,
                    tags = EXCLUDED.tags,
                    verified = EXCLUDED.verified,
                    revision = contract_metadata.revision + 1,
                    network = EXCLUDED.network,
                    updated_at = NOW()
                 RETURNING contract_id, name, description, project_url, source_repo, tags, verified, revision, network",
            )
            .bind(contract_id)
            .bind(&input.name)
            .bind(&input.description)
            .bind(&input.project_url)
            .bind(&input.source_repo)
            .bind(&input.tags)
            .bind(input.verified)
            .bind(network)
            .fetch_one(&mut *tx)
            .await?
        }
        Some(0) => {
            let inserted = sqlx::query_as::<_, ContractMetadata>(
                "INSERT INTO contract_metadata
                    (contract_id, name, description, project_url, source_repo, tags, verified, revision, network, updated_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, NOW())
                 ON CONFLICT (contract_id) DO NOTHING
                 RETURNING contract_id, name, description, project_url, source_repo, tags, verified, revision, network",
            )
            .bind(contract_id)
            .bind(&input.name)
            .bind(&input.description)
            .bind(&input.project_url)
            .bind(&input.source_repo)
            .bind(&input.tags)
            .bind(input.verified)
            .bind(network)
            .fetch_optional(&mut *tx)
            .await?;

            match inserted {
                Some(row) => row,
                None => {
                    let current: Option<i64> = sqlx::query_scalar(
                        "SELECT revision FROM contract_metadata WHERE contract_id = $1",
                    )
                    .bind(contract_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                    return Err(MetadataUpsertError::Conflict(MetadataConflict {
                        contract_id: contract_id.to_string(),
                        expected_revision: 0,
                        current_revision: current,
                    }));
                }
            }
        }
        Some(exp) => {
            let updated = sqlx::query_as::<_, ContractMetadata>(
                "UPDATE contract_metadata
                 SET name = $2,
                     description = $3,
                     project_url = $4,
                     source_repo = $5,
                     tags = $6,
                     verified = $7,
                     revision = revision + 1,
                     network = $8,
                     updated_at = NOW()
                 WHERE contract_id = $1 AND revision = $9
                 RETURNING contract_id, name, description, project_url, source_repo, tags, verified, revision, network",
            )
            .bind(contract_id)
            .bind(&input.name)
            .bind(&input.description)
            .bind(&input.project_url)
            .bind(&input.source_repo)
            .bind(&input.tags)
            .bind(input.verified)
            .bind(network)
            .bind(exp)
            .fetch_optional(&mut *tx)
            .await?;

            match updated {
                Some(row) => row,
                None => {
                    let current: Option<i64> = sqlx::query_scalar(
                        "SELECT revision FROM contract_metadata WHERE contract_id = $1",
                    )
                    .bind(contract_id)
                    .fetch_optional(&mut *tx)
                    .await?;
                    return Err(MetadataUpsertError::Conflict(MetadataConflict {
                        contract_id: contract_id.to_string(),
                        expected_revision: exp,
                        current_revision: current,
                    }));
                }
            }
        }
    };

    record_metadata_revision_snapshot(&mut tx, &saved, network).await;
    tx.commit().await?;

    Ok(saved.with_revision_metadata(Some(network.to_string())))
}

/// Create or update a contract's label (admin only, backward-compatible
/// unconditional upsert that increments `revision`).
pub async fn upsert_contract_metadata(
    pool: &PgPool,
    contract_id: &str,
    input: UpsertContractMetadata,
) -> sqlx::Result<ContractMetadata> {
    let network = input
        .network
        .clone()
        .unwrap_or_else(|| crate::contract_specs::current_network_id(None));
    let row = sqlx::query_as::<_, ContractMetadata>(
        "INSERT INTO contract_metadata
            (contract_id, name, description, project_url, source_repo, tags, verified, revision, network, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, 1, $8, NOW())
         ON CONFLICT (contract_id) DO UPDATE SET
            name = EXCLUDED.name,
            description = EXCLUDED.description,
            project_url = EXCLUDED.project_url,
            source_repo = EXCLUDED.source_repo,
            tags = EXCLUDED.tags,
            verified = EXCLUDED.verified,
            revision = contract_metadata.revision + 1,
            network = EXCLUDED.network,
            updated_at = NOW()
         RETURNING contract_id, name, description, project_url, source_repo, tags, verified, revision, network",
    )
    .bind(contract_id)
    .bind(input.name)
    .bind(input.description)
    .bind(input.project_url)
    .bind(input.source_repo)
    .bind(input.tags)
    .bind(input.verified)
    .bind(&network)
    .fetch_one(pool)
    .await?;
    Ok(row.with_revision_metadata(Some(network)))
}

/// Remove a contract's label (admin only) and record a `"deleted"` history entry (#1766).
pub async fn delete_contract_metadata_with_provenance(
    pool: &PgPool,
    contract_id: &str,
    ctx: MetadataWriteContext,
) -> Result<bool, AppError> {
    let source = match ctx.source.as_deref() {
        Some(raw) => validate_provenance_source(raw)?,
        None => "manual".to_string(),
    };
    let actor = sanitize_actor(ctx.actor.as_deref());
    let reason = validate_change_reason(ctx.reason.as_deref())?;
    let tenant_id = ctx.tenant_id.as_deref();

    let mut tx = pool.begin().await?;

    let existing = sqlx::query(
        "SELECT contract_id, name, description, project_url, source_repo, tags, verified, version
         FROM contract_metadata
         WHERE contract_id = $1
           AND ($2::text IS NULL OR tenant_id IS NULL OR tenant_id = $2)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(row) = existing else {
        return Ok(false);
    };

    use sqlx::Row;
    let previous = ContractMetadata {
        contract_id: row.try_get("contract_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        project_url: row.try_get("project_url")?,
        source_repo: row.try_get("source_repo")?,
        tags: row.try_get("tags")?,
        verified: row.try_get("verified")?,
    };
    let next_version: i64 = row.try_get::<i64, _>("version").unwrap_or(1) + 1;

    let result = sqlx::query(
        "DELETE FROM contract_metadata
         WHERE contract_id = $1
           AND ($2::text IS NULL OR tenant_id IS NULL OR tenant_id = $2)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .execute(&mut *tx)
    .await?;

    if result.rows_affected() == 0 {
        return Ok(false);
    }

    let changed_fields = diff_metadata_fields(Some(&previous), None);
    let previous_snapshot = serde_json::to_value(&previous).ok();

    sqlx::query(
        "INSERT INTO contract_metadata_history
            (contract_id, tenant_id, version, action, source, actor, reason,
             previous_snapshot, new_snapshot, changed_fields)
         VALUES ($1, $2, $3, 'deleted', $4, $5, $6, $7, NULL, $8)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .bind(next_version)
    .bind(&source)
    .bind(&actor)
    .bind(&reason)
    .bind(previous_snapshot)
    .bind(&changed_fields)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(true)
}

/// Remove a contract's label (admin only).
pub async fn delete_contract_metadata(pool: &PgPool, contract_id: &str) -> sqlx::Result<bool> {
    let result = sqlx::query("DELETE FROM contract_metadata WHERE contract_id = $1")
        .bind(contract_id)
        .execute(pool)
        .await?;
    Ok(result.rows_affected() > 0)
}

/// Bulk import labels with provenance tracking, recording `"imported"` history entries.
pub async fn bulk_import_with_provenance(
    pool: &PgPool,
    entries: Vec<(String, UpsertContractMetadata)>,
    tenant_id: Option<String>,
    actor: Option<String>,
) -> Result<usize, AppError> {
    let mut count = 0;
    for (contract_id, input) in entries {
        let ctx = MetadataWriteContext {
            tenant_id: tenant_id.clone(),
            actor: actor.clone(),
            source: Some("bulk_import".to_string()),
            reason: input.reason.clone(),
        };
        upsert_contract_metadata_with_provenance(pool, &contract_id, input, ctx).await?;
        count += 1;
    }
    Ok(count)
}

/// Bulk import labels from a parsed JSON/YAML list, e.g. via the `schema_cli`
/// or a dedicated admin endpoint. Returns the number of rows written.
pub async fn bulk_import(
    pool: &PgPool,
    entries: Vec<(String, UpsertContractMetadata)>,
) -> sqlx::Result<usize> {
    let mut count = 0;
    for (contract_id, input) in entries {
        upsert_contract_metadata(pool, &contract_id, input).await?;
        count += 1;
    }
    Ok(count)
}

/// Fetch provenance details for a contract's metadata, scoped by `tenant_id`
/// when multi-tenancy is enabled (#1766).
pub async fn get_contract_metadata_provenance(
    pool: &PgPool,
    contract_id: &str,
    tenant_id: Option<&str>,
) -> sqlx::Result<Option<ContractMetadataProvenance>> {
    sqlx::query_as::<_, ContractMetadataProvenance>(
        "SELECT m.contract_id,
                m.source,
                m.updated_by,
                m.version,
                m.verified,
                m.created_at,
                m.updated_at,
                COALESCE(h.revision_count, 0)::bigint AS revision_count,
                h.latest_action,
                h.latest_changed_at
         FROM contract_metadata m
         LEFT JOIN LATERAL (
             SELECT COUNT(*) AS revision_count,
                    (ARRAY_AGG(action ORDER BY changed_at DESC, id DESC))[1] AS latest_action,
                    MAX(changed_at) AS latest_changed_at
             FROM contract_metadata_history
             WHERE contract_id = m.contract_id
               AND ($2::text IS NULL OR tenant_id IS NULL OR tenant_id = $2)
         ) h ON TRUE
         WHERE m.contract_id = $1
           AND ($2::text IS NULL OR m.tenant_id IS NULL OR m.tenant_id = $2)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .fetch_optional(pool)
    .await
}

/// Fetch paginated metadata change history for a contract, scoped by
/// `tenant_id` when multi-tenancy is enabled (#1766).
pub async fn get_contract_metadata_history(
    pool: &PgPool,
    contract_id: &str,
    tenant_id: Option<&str>,
    action: Option<&str>,
    source: Option<&str>,
    limit: i64,
    offset: i64,
) -> sqlx::Result<(Vec<ContractMetadataHistoryEntry>, i64)> {
    let rows = sqlx::query_as::<_, ContractMetadataHistoryEntry>(
        "SELECT id, contract_id, version, action, source, actor, reason,
                changed_fields, previous_snapshot, new_snapshot, changed_at
         FROM contract_metadata_history
         WHERE contract_id = $1
           AND ($2::text IS NULL OR tenant_id IS NULL OR tenant_id = $2)
           AND ($3::text IS NULL OR action = $3)
           AND ($4::text IS NULL OR source = $4)
         ORDER BY changed_at DESC, id DESC
         LIMIT $5 OFFSET $6",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .bind(action)
    .bind(source)
    .bind(limit)
    .bind(offset)
    .fetch_all(pool)
    .await?;

    let total: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)
         FROM contract_metadata_history
         WHERE contract_id = $1
           AND ($2::text IS NULL OR tenant_id IS NULL OR tenant_id = $2)
           AND ($3::text IS NULL OR action = $3)
           AND ($4::text IS NULL OR source = $4)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .bind(action)
    .bind(source)
    .fetch_one(pool)
    .await?;

    Ok((rows, total))
}

/// Convenience helper for enriching notification templates / event
/// responses: returns the display name if a label is known, otherwise the
/// raw contract id unchanged.
pub fn display_name(contract_id: &str, metadata: Option<&ContractMetadata>) -> String {
    match metadata {
        Some(m) => m.name.clone(),
        None => contract_id.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_CONTRACT: &str = "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA";

    #[test]
    fn parse_if_match_accepts_quoted_weak_and_composite_etags() {
        assert_eq!(parse_if_match_revision(None).unwrap(), None);
        assert_eq!(parse_if_match_revision(Some("  ")).unwrap(), None);
        assert_eq!(parse_if_match_revision(Some("\"3\"")).unwrap(), Some(3));
        assert_eq!(parse_if_match_revision(Some("W/\"7\"")).unwrap(), Some(7));
        assert_eq!(
            parse_if_match_revision(Some(&format!("\"{TEST_CONTRACT}:12\""))).unwrap(),
            Some(12)
        );
        assert_eq!(
            parse_if_match_revision(Some(&format!("\"testnet:{TEST_CONTRACT}:5\""))).unwrap(),
            Some(5)
        );
    }

    #[test]
    fn parse_if_match_rejects_wildcard_multi_and_malformed() {
        assert!(parse_if_match_revision(Some("*")).is_err());
        assert!(parse_if_match_revision(Some("\"1\", \"2\"")).is_err());
        assert!(parse_if_match_revision(Some("\"-1\"")).is_err());
        assert!(parse_if_match_revision(Some("\"not-a-number\"")).is_err());
    }

    #[test]
    fn resolve_expected_revision_rejects_body_header_mismatch() {
        assert_eq!(resolve_expected_revision(Some(4), Some("\"4\"")).unwrap(), Some(4));
        assert_eq!(resolve_expected_revision(None, Some("\"4\"")).unwrap(), Some(4));
        assert_eq!(resolve_expected_revision(Some(4), None).unwrap(), Some(4));
        assert!(resolve_expected_revision(Some(4), Some("\"5\"")).is_err());
    }

    #[test]
    fn optimistic_concurrency_check_enforces_revisions() {
        // Unconditional create / update
        assert_eq!(check_optimistic_concurrency(TEST_CONTRACT, None, None).unwrap(), 1);
        assert_eq!(check_optimistic_concurrency(TEST_CONTRACT, Some(2), None).unwrap(), 3);

        // Create-only guard
        assert_eq!(check_optimistic_concurrency(TEST_CONTRACT, None, Some(0)).unwrap(), 1);
        let err = check_optimistic_concurrency(TEST_CONTRACT, Some(1), Some(0)).unwrap_err();
        assert_eq!(err.expected_revision, 0);
        assert_eq!(err.current_revision, Some(1));

        // Matching revision succeeds and advances
        assert_eq!(check_optimistic_concurrency(TEST_CONTRACT, Some(3), Some(3)).unwrap(), 4);

        // Stale revision fails with conflict
        let err = check_optimistic_concurrency(TEST_CONTRACT, Some(5), Some(3)).unwrap_err();
        assert_eq!(err.expected_revision, 3);
        assert_eq!(err.current_revision, Some(5));

        // Update against missing record fails with conflict
        let err = check_optimistic_concurrency(TEST_CONTRACT, None, Some(1)).unwrap_err();
        assert_eq!(err.current_revision, None);
    }

    #[test]
    fn contract_metadata_computes_deterministic_etag() {
        let meta = ContractMetadata {
            contract_id: TEST_CONTRACT.to_string(),
            name: "USDC".to_string(),
            description: None,
            project_url: None,
            source_repo: None,
            tags: vec!["stablecoin".to_string()],
            verified: true,
            revision: 4,
            network: Some("mainnet".to_string()),
            etag: None,
        }
        .with_revision_metadata(None);

        assert_eq!(meta.etag.as_deref(), Some("\"CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA:4\""));
    }
}
