//! Data warehouse export integrations (BigQuery, Snowflake).
//!
//! This module extends the existing `parquet_export` pipeline so that
//! exported event batches can be loaded directly into external analytics
//! warehouses instead of (or in addition to) local/S3 parquet files.

pub mod bigquery;
pub mod snowflake;
pub mod schema_mapping;
pub mod incremental;
pub mod transform;

use std::fmt;

/// Supported destination warehouses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WarehouseKind {
    BigQuery,
    Snowflake,
}

impl fmt::Display for WarehouseKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WarehouseKind::BigQuery => write!(f, "bigquery"),
            WarehouseKind::Snowflake => write!(f, "snowflake"),
        }
    }
}

/// Configuration shared by all warehouse exporters.
#[derive(Debug, Clone)]
pub struct WarehouseExportConfig {
    pub kind: WarehouseKind,
    pub dataset_or_schema: String,
    pub table: String,
    /// If true, only rows newer than the last watermark are exported.
    pub incremental: bool,
    /// Column used to track incremental progress (usually `ingested_at`).
    pub watermark_column: String,
    /// Max rows per batch sent to the warehouse API.
    pub batch_size: usize,
}

impl Default for WarehouseExportConfig {
    fn default() -> Self {
        Self {
            kind: WarehouseKind::BigQuery,
            dataset_or_schema: "soroban_pulse".to_string(),
            table: "events".to_string(),
            incremental: true,
            watermark_column: "ingested_at".to_string(),
            batch_size: 5_000,
        }
    }
}

/// Result of a single warehouse export run.
#[derive(Debug, Clone, Default)]
pub struct WarehouseExportResult {
    pub rows_exported: u64,
    pub batches: u32,
    pub last_watermark: Option<String>,
    pub errors: Vec<String>,
}

/// Trait implemented by each warehouse-specific client.
pub trait WarehouseExporter {
    /// Export a slice of already-serialized rows (as JSON objects) to the
    /// warehouse table described by `config`.
    fn export_rows(
        &self,
        config: &WarehouseExportConfig,
        rows: &[serde_json::Value],
    ) -> Result<WarehouseExportResult, WarehouseError>;

    /// Ensure the destination table exists and matches the expected schema,
    /// creating or altering it if necessary.
    fn ensure_schema(&self, config: &WarehouseExportConfig) -> Result<(), WarehouseError>;
}

#[derive(Debug, Clone)]
pub enum WarehouseError {
    Auth(String),
    Schema(String),
    Network(String),
    Serialization(String),
}

impl fmt::Display for WarehouseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            WarehouseError::Auth(m) => write!(f, "warehouse auth error: {m}"),
            WarehouseError::Schema(m) => write!(f, "warehouse schema error: {m}"),
            WarehouseError::Network(m) => write!(f, "warehouse network error: {m}"),
            WarehouseError::Serialization(m) => write!(f, "warehouse serialization error: {m}"),
        }
    }
}

impl std::error::Error for WarehouseError {}

impl WarehouseError {
    /// Stable, machine-readable error code for warehouse failures (Issue #1764).
    pub fn stable_code(&self) -> &'static str {
        match self {
            WarehouseError::Auth(_) => "WAREHOUSE_AUTH_ERROR",
            WarehouseError::Schema(_) => "WAREHOUSE_SCHEMA_ERROR",
            WarehouseError::Network(_) => "WAREHOUSE_NETWORK_ERROR",
            WarehouseError::Serialization(_) => "WAREHOUSE_SERIALIZATION_ERROR",
        }
    }

    /// Structured retry guidance for warehouse failures (Issue #1764).
    pub fn retry_guidance(&self) -> crate::error::RetryGuidance {
        match self {
            WarehouseError::Network(_) => crate::error::RetryGuidance::retryable_after(
                5,
                "exponential_jitter",
                "Transient warehouse network failure; retry with exponential backoff and jitter.",
            ),
            WarehouseError::Auth(_) => crate::error::RetryGuidance::non_retryable(
                "Warehouse credentials are invalid or expired; update credentials before retrying.",
            ),
            WarehouseError::Schema(_) => crate::error::RetryGuidance::non_retryable(
                "Warehouse schema mismatch; reconcile table schema before retrying.",
            ),
            WarehouseError::Serialization(_) => crate::error::RetryGuidance::non_retryable(
                "Row serialization failed; inspect payload schema before retrying.",
            ),
        }
    }
}

impl From<WarehouseError> for crate::error::AppError {
    fn from(err: WarehouseError) -> Self {
        match err {
            // Never echo credential/auth details into API responses or client errors.
            WarehouseError::Auth(_) => {
                tracing::error!(code = "WAREHOUSE_AUTH_ERROR", "Warehouse authentication failed");
                crate::error::AppError::internal("warehouse authentication failed")
            }
            WarehouseError::Schema(msg) => crate::error::AppError::validation(format!(
                "warehouse schema error: {msg}"
            )),
            WarehouseError::Network(msg) => {
                tracing::warn!(code = "WAREHOUSE_NETWORK_ERROR", error = %msg, "Warehouse network error");
                crate::error::AppError::internal("warehouse network error")
            }
            WarehouseError::Serialization(msg) => crate::error::AppError::validation(format!(
                "warehouse serialization error: {msg}"
            )),
        }
    }
}

/// Returns `true` when an export watermark still falls within the active
/// retention window (Issue #1763). If a retention cutoff has moved past the
/// watermark, cached warehouse plans/watermarks should be invalidated.
pub fn is_watermark_within_retention(
    watermark_unix_secs: u64,
    retention_cutoff_unix_secs: Option<u64>,
) -> bool {
    !crate::query_cache::is_stale_for_retention(watermark_unix_secs, retention_cutoff_unix_secs)
}

/// Entry point used by `parquet_export` to fan out a batch of rows to a
/// configured warehouse destination after (or instead of) writing parquet.
pub fn export_to_warehouse(
    exporter: &dyn WarehouseExporter,
    config: &WarehouseExportConfig,
    rows: &[serde_json::Value],
) -> Result<WarehouseExportResult, WarehouseError> {
    exporter.ensure_schema(config)?;

    let transformed = transform::apply_default_transforms(rows);

    if config.incremental {
        incremental::export_incremental(exporter, config, &transformed)
    } else {
        exporter.export_rows(config, &transformed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warehouse_error_codes_and_retry_guidance() {
        let net = WarehouseError::Network("timeout".into());
        assert_eq!(net.stable_code(), "WAREHOUSE_NETWORK_ERROR");
        assert!(net.retry_guidance().retryable);
        assert_eq!(net.retry_guidance().retry_after_seconds, Some(5));

        let auth = WarehouseError::Auth("secret_token=xyz".into());
        assert_eq!(auth.stable_code(), "WAREHOUSE_AUTH_ERROR");
        assert!(!auth.retry_guidance().retryable);

        // Converting auth error to AppError must not leak secret material.
        let app_err: crate::error::AppError = auth.into();
        let problem = app_err.to_problem_detail(None);
        let serialized = serde_json::to_string(&problem).unwrap();
        assert!(!serialized.contains("secret_token"));
        assert!(!serialized.contains("xyz"));
    }

    #[test]
    fn watermark_retention_window_check() {
        assert!(!is_watermark_within_retention(100, Some(200)));
        assert!(is_watermark_within_retention(200, Some(200)));
        assert!(is_watermark_within_retention(50, None));
    }
}
