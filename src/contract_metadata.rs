//! Contract labels, metadata registry, provenance, and change history (#1066, #1766).
//!
//! Contract IDs (`C...` 56-char strkeys) are meaningless to humans on their
//! own. This module lets operators attach a human-readable label (name,
//! project, source repo, tags, verified flag) to a contract id so that the
//! API, dashboard and notification templates can show something friendlier
//! than a raw strkey.
//!
//! Every metadata mutation also records provenance (`source`, sanitized
//! `actor`, monotonic `version`, optional `reason`) and appends an immutable
//! snapshot to `contract_metadata_history`, scoped by `tenant_id` when
//! multi-tenancy is active.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgPool;

use crate::error::AppError;

/// Allowed provenance sources for contract metadata mutations.
pub const ALLOWED_PROVENANCE_SOURCES: &[&str] = &[
    "manual",
    "bulk_import",
    "onchain",
    "verified_registry",
    "api",
];

/// Allowed change history action types.
pub const ALLOWED_HISTORY_ACTIONS: &[&str] = &["created", "updated", "deleted", "imported"];

/// Maximum length of a sanitized actor identifier stored in provenance/history.
pub const MAX_ACTOR_LEN: usize = 128;

/// Maximum length of an optional change reason note.
pub const MAX_REASON_LEN: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow, utoipa::ToSchema)]
pub struct ContractMetadata {
    pub contract_id: String,
    pub name: String,
    pub description: Option<String>,
    pub project_url: Option<String>,
    pub source_repo: Option<String>,
    pub tags: Vec<String>,
    pub verified: bool,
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
    /// Optional provenance source (defaults to `"manual"`).
    #[serde(default)]
    pub source: Option<String>,
    /// Optional human-readable reason for the metadata change.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Sanitized provenance metadata for a contract's current registry entry (#1766).
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow, utoipa::ToSchema)]
pub struct ContractMetadataProvenance {
    pub contract_id: String,
    pub source: String,
    pub updated_by: Option<String>,
    pub version: i64,
    pub verified: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub revision_count: i64,
    pub latest_action: Option<String>,
    pub latest_changed_at: Option<DateTime<Utc>>,
}

/// A single immutable revision entry in `contract_metadata_history` (#1766).
#[derive(Debug, Clone, Serialize, Deserialize, sqlx::FromRow, utoipa::ToSchema)]
pub struct ContractMetadataHistoryEntry {
    pub id: i64,
    pub contract_id: String,
    pub version: i64,
    pub action: String,
    pub source: String,
    pub actor: Option<String>,
    pub reason: Option<String>,
    pub changed_fields: Vec<String>,
    pub previous_snapshot: Option<Value>,
    pub new_snapshot: Option<Value>,
    pub changed_at: DateTime<Utc>,
}

/// Paginated response envelope for contract metadata change history (#1766).
#[derive(Debug, Clone, Serialize, Deserialize, utoipa::ToSchema)]
pub struct ContractMetadataHistoryResponse {
    pub contract_id: String,
    pub total: i64,
    pub limit: i64,
    pub offset: i64,
    pub has_more: bool,
    pub history: Vec<ContractMetadataHistoryEntry>,
}

/// Validated query parameters for `GET /v1/contracts/{contract_id}/metadata/history`.
#[derive(Debug, Clone, Default, Deserialize, utoipa::ToSchema)]
pub struct MetadataHistoryQuery {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
    pub action: Option<String>,
    pub source: Option<String>,
}

/// Context attached to a metadata write operation for provenance tracking.
#[derive(Debug, Clone, Default)]
pub struct MetadataWriteContext {
    pub tenant_id: Option<String>,
    pub actor: Option<String>,
    pub source: Option<String>,
    pub reason: Option<String>,
}

/// Validate an untrusted provenance source string.
/// Rejects unknown values without echoing raw untrusted input.
pub fn validate_provenance_source(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if ALLOWED_PROVENANCE_SOURCES.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::Validation(
            "invalid metadata provenance source: expected one of manual, bulk_import, onchain, verified_registry, api"
                .to_string(),
        ))
    }
}

/// Validate an untrusted history action filter string.
pub fn validate_history_action(raw: &str) -> Result<String, AppError> {
    let normalized = raw.trim().to_ascii_lowercase();
    if ALLOWED_HISTORY_ACTIONS.contains(&normalized.as_str()) {
        Ok(normalized)
    } else {
        Err(AppError::Validation(
            "invalid metadata history action: expected one of created, updated, deleted, imported"
                .to_string(),
        ))
    }
}

/// Sanitize an untrusted actor identifier so secrets (bearer tokens, API keys,
/// credentials) and control characters are never persisted or logged.
pub fn sanitize_actor(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("bearer ")
        || lower.starts_with("basic ")
        || lower.starts_with("sk_")
        || lower.starts_with("pk_")
        || lower.contains("api_key=")
        || lower.contains("secret=")
        || lower.contains("token=")
        || lower.contains("password=")
    {
        return Some("redacted-credential".to_string());
    }
    let cleaned: String = trimmed
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_ACTOR_LEN)
        .collect();
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

/// Validate an optional change reason note.
pub fn validate_change_reason(raw: Option<&str>) -> Result<Option<String>, AppError> {
    let Some(raw) = raw else { return Ok(None) };
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > MAX_REASON_LEN {
        return Err(AppError::Validation(format!(
            "metadata change reason exceeds maximum length of {MAX_REASON_LEN} characters"
        )));
    }
    if trimmed.chars().any(|c| c.is_control() && c != '\n' && c != '\t') {
        return Err(AppError::Validation(
            "metadata change reason contains invalid control characters".to_string(),
        ));
    }
    Ok(Some(trimmed.to_string()))
}

/// Compute the deterministic, sorted list of field names that changed between
/// two metadata snapshots.
pub fn diff_metadata_fields(
    previous: Option<&ContractMetadata>,
    next: Option<&ContractMetadata>,
) -> Vec<String> {
    match (previous, next) {
        (None, Some(_)) | (Some(_), None) => vec![
            "description".to_string(),
            "name".to_string(),
            "project_url".to_string(),
            "source_repo".to_string(),
            "tags".to_string(),
            "verified".to_string(),
        ],
        (None, None) => Vec::new(),
        (Some(prev), Some(curr)) => {
            let mut changed = Vec::new();
            if prev.description != curr.description {
                changed.push("description".to_string());
            }
            if prev.name != curr.name {
                changed.push("name".to_string());
            }
            if prev.project_url != curr.project_url {
                changed.push("project_url".to_string());
            }
            if prev.source_repo != curr.source_repo {
                changed.push("source_repo".to_string());
            }
            if prev.tags != curr.tags {
                changed.push("tags".to_string());
            }
            if prev.verified != curr.verified {
                changed.push("verified".to_string());
            }
            changed
        }
    }
}

/// Fetch a single contract's metadata, if any label has been registered.
pub async fn get_contract_metadata(
    pool: &PgPool,
    contract_id: &str,
) -> sqlx::Result<Option<ContractMetadata>> {
    sqlx::query_as::<_, ContractMetadata>(
        "SELECT contract_id, name, description, project_url, source_repo, tags, verified
         FROM contract_metadata
         WHERE contract_id = $1",
    )
    .bind(contract_id)
    .fetch_optional(pool)
    .await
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
    sqlx::query_as::<_, ContractMetadata>(
        "SELECT contract_id, name, description, project_url, source_repo, tags, verified
         FROM contract_metadata
         WHERE contract_id = ANY($1)",
    )
    .bind(contract_ids)
    .fetch_all(pool)
    .await
}

/// Create or update a contract's label (admin only), recording provenance and
/// appending an immutable history entry (#1766).
pub async fn upsert_contract_metadata_with_provenance(
    pool: &PgPool,
    contract_id: &str,
    input: UpsertContractMetadata,
    ctx: MetadataWriteContext,
) -> Result<ContractMetadata, AppError> {
    let source = match ctx.source.as_deref().or(input.source.as_deref()) {
        Some(raw) => validate_provenance_source(raw)?,
        None => "manual".to_string(),
    };
    let actor = sanitize_actor(ctx.actor.as_deref());
    let reason = validate_change_reason(ctx.reason.as_deref().or(input.reason.as_deref()))?;
    let tenant_id = ctx.tenant_id.as_deref();

    let mut tx = pool.begin().await?;

    let previous = sqlx::query_as::<_, ContractMetadata>(
        "SELECT contract_id, name, description, project_url, source_repo, tags, verified
         FROM contract_metadata
         WHERE contract_id = $1
           AND ($2::text IS NULL OR tenant_id IS NULL OR tenant_id = $2)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .fetch_optional(&mut *tx)
    .await?;

    let row = sqlx::query(
        "INSERT INTO contract_metadata
            (contract_id, name, description, project_url, source_repo, tags, verified,
             source, updated_by, tenant_id, version, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, 1, NOW())
         ON CONFLICT (contract_id) DO UPDATE SET
            name = EXCLUDED.name,
            description = EXCLUDED.description,
            project_url = EXCLUDED.project_url,
            source_repo = EXCLUDED.source_repo,
            tags = EXCLUDED.tags,
            verified = EXCLUDED.verified,
            source = EXCLUDED.source,
            updated_by = EXCLUDED.updated_by,
            tenant_id = COALESCE(contract_metadata.tenant_id, EXCLUDED.tenant_id),
            version = contract_metadata.version + 1,
            updated_at = NOW()
         RETURNING contract_id, name, description, project_url, source_repo, tags, verified, version",
    )
    .bind(contract_id)
    .bind(&input.name)
    .bind(&input.description)
    .bind(&input.project_url)
    .bind(&input.source_repo)
    .bind(&input.tags)
    .bind(input.verified)
    .bind(&source)
    .bind(&actor)
    .bind(tenant_id)
    .fetch_one(&mut *tx)
    .await?;

    use sqlx::Row;
    let metadata = ContractMetadata {
        contract_id: row.try_get("contract_id")?,
        name: row.try_get("name")?,
        description: row.try_get("description")?,
        project_url: row.try_get("project_url")?,
        source_repo: row.try_get("source_repo")?,
        tags: row.try_get("tags")?,
        verified: row.try_get("verified")?,
    };
    let version: i64 = row.try_get("version")?;

    let action = if source == "bulk_import" {
        "imported"
    } else if previous.is_some() {
        "updated"
    } else {
        "created"
    };
    let changed_fields = diff_metadata_fields(previous.as_ref(), Some(&metadata));
    let previous_snapshot = previous.as_ref().and_then(|p| serde_json::to_value(p).ok());
    let new_snapshot = serde_json::to_value(&metadata).ok();

    sqlx::query(
        "INSERT INTO contract_metadata_history
            (contract_id, tenant_id, version, action, source, actor, reason,
             previous_snapshot, new_snapshot, changed_fields)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
    )
    .bind(contract_id)
    .bind(tenant_id)
    .bind(version)
    .bind(action)
    .bind(&source)
    .bind(&actor)
    .bind(&reason)
    .bind(previous_snapshot)
    .bind(new_snapshot)
    .bind(&changed_fields)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(metadata)
}

/// Create or update a contract's label (admin only).
/// Preserves the original signature for existing callers while recording
/// default `"manual"` provenance.
pub async fn upsert_contract_metadata(
    pool: &PgPool,
    contract_id: &str,
    input: UpsertContractMetadata,
) -> sqlx::Result<ContractMetadata> {
    sqlx::query_as::<_, ContractMetadata>(
        "INSERT INTO contract_metadata
            (contract_id, name, description, project_url, source_repo, tags, verified, updated_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
         ON CONFLICT (contract_id) DO UPDATE SET
            name = EXCLUDED.name,
            description = EXCLUDED.description,
            project_url = EXCLUDED.project_url,
            source_repo = EXCLUDED.source_repo,
            tags = EXCLUDED.tags,
            verified = EXCLUDED.verified,
            updated_at = NOW()
         RETURNING contract_id, name, description, project_url, source_repo, tags, verified",
    )
    .bind(contract_id)
    .bind(input.name)
    .bind(input.description)
    .bind(input.project_url)
    .bind(input.source_repo)
    .bind(input.tags)
    .bind(input.verified)
    .fetch_one(pool)
    .await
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

    fn sample_metadata(name: &str, verified: bool) -> ContractMetadata {
        ContractMetadata {
            contract_id: "CA7QYNF7SOWQ3GLR2BGMZEHXAVIRZA4KVWLTJJFC7MGXUA74P7UJUWDA".to_string(),
            name: name.to_string(),
            description: Some("Sample token".to_string()),
            project_url: Some("https://example.org".to_string()),
            source_repo: Some("https://github.com/example/token".to_string()),
            tags: vec!["sep41".to_string()],
            verified,
        }
    }

    #[test]
    fn validate_provenance_source_accepts_known_and_rejects_unknown() {
        for src in ALLOWED_PROVENANCE_SOURCES {
            assert_eq!(validate_provenance_source(src).unwrap(), *src);
        }
        assert_eq!(validate_provenance_source("  MANUAL  ").unwrap(), "manual");
        let err = validate_provenance_source("untrusted_secret_source").unwrap_err();
        let msg = err.to_string();
        assert!(!msg.contains("untrusted_secret_source"));
    }

    #[test]
    fn validate_history_action_accepts_known_and_rejects_unknown() {
        for action in ALLOWED_HISTORY_ACTIONS {
            assert_eq!(validate_history_action(action).unwrap(), *action);
        }
        assert_eq!(validate_history_action(" UPDATED ").unwrap(), "updated");
        assert!(validate_history_action("drop_table").is_err());
    }

    #[test]
    fn sanitize_actor_redacts_secrets_and_strips_control_chars() {
        assert_eq!(sanitize_actor(None), None);
        assert_eq!(sanitize_actor(Some("   ")), None);
        assert_eq!(
            sanitize_actor(Some("ops-admin@example.com")).as_deref(),
            Some("ops-admin@example.com")
        );
        assert_eq!(
            sanitize_actor(Some("Bearer super-secret-jwt")).as_deref(),
            Some("redacted-credential")
        );
        assert_eq!(
            sanitize_actor(Some("sk_live_123456")).as_deref(),
            Some("redacted-credential")
        );
        assert_eq!(
            sanitize_actor(Some("actor\r\ninjected")).as_deref(),
            Some("actorinjected")
        );
        let long = "a".repeat(200);
        assert_eq!(sanitize_actor(Some(&long)).unwrap().len(), MAX_ACTOR_LEN);
    }

    #[test]
    fn validate_change_reason_enforces_bounds_and_control_chars() {
        assert_eq!(validate_change_reason(None).unwrap(), None);
        assert_eq!(validate_change_reason(Some("   ")).unwrap(), None);
        assert_eq!(
            validate_change_reason(Some("Verified source repository")).unwrap().as_deref(),
            Some("Verified source repository")
        );
        assert!(validate_change_reason(Some(&"x".repeat(MAX_REASON_LEN + 1))).is_err());
        assert!(validate_change_reason(Some("bad\x00reason")).is_err());
    }

    #[test]
    fn diff_metadata_fields_detects_exact_changes() {
        let a = sample_metadata("Token A", false);
        let b = sample_metadata("Token B", true);
        assert_eq!(diff_metadata_fields(Some(&a), Some(&a)), Vec::<String>::new());
        assert_eq!(
            diff_metadata_fields(Some(&a), Some(&b)),
            vec!["name".to_string(), "verified".to_string()]
        );
        assert_eq!(diff_metadata_fields(None, Some(&a)).len(), 6);
        assert_eq!(diff_metadata_fields(Some(&a), None).len(), 6);
    }
}
