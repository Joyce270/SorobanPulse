use moka::future::Cache;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

pub const MIN_TTL_SECS: u64 = 300;   // 5 min
pub const MAX_TTL_SECS: u64 = 3600;  // 60 min
pub const DEFAULT_TTL_SECS: u64 = 300;
pub const DEFAULT_MAX_CAPACITY: u64 = 1_000;

/// Cache statistics for monitoring
#[derive(Debug, Clone)]
pub struct CacheStats {
    pub hits: u64,
    pub misses: u64,
    pub invalidations: u64,
}

impl CacheStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 { 0.0 } else { self.hits as f64 / total as f64 }
    }
}

/// Invalidation trigger types
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InvalidationTrigger {
    EventIngestion,
    TenantProvisioning,
    ConfigUpdate,
    RetentionPrune,
    RetentionPolicyChange,
    Manual,
}

/// Retention event describing pruned rows, dropped partitions, or a policy
/// update that requires invalidating cached query results (Issue #1763).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionInvalidationEvent {
    /// Configured retention window in days (`0` means disabled).
    pub retention_days: u64,
    /// Number of event rows deleted by pruning.
    #[serde(default)]
    pub pruned_rows: u64,
    /// Partition table names dropped during retention enforcement.
    #[serde(default)]
    pub dropped_partitions: Vec<String>,
    /// True when the retention policy itself was updated.
    #[serde(default)]
    pub policy_changed: bool,
    /// Optional retention cutoff timestamp (Unix seconds). Cached results
    /// referencing data older than this cutoff are stale.
    #[serde(default)]
    pub cutoff_unix_secs: Option<u64>,
    /// Optional tenant scope. When set, only cache entries scoped to this
    /// tenant are invalidated, preserving tenant isolation.
    #[serde(default)]
    pub tenant_id: Option<String>,
}

/// Outcome of a retention-aware cache invalidation pass.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetentionInvalidationResult {
    pub invalidated: bool,
    pub invalidated_keys: usize,
    pub full_flush: bool,
    pub retention_epoch: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tenant_id: Option<String>,
}

/// Validate untrusted input in a [`RetentionInvalidationEvent`].
pub fn validate_retention_event(event: &RetentionInvalidationEvent) -> Result<(), String> {
    if let Some(ref tid) = event.tenant_id {
        let trimmed = tid.trim();
        if trimmed.is_empty()
            || trimmed.len() > 128
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err("invalid tenant_id".to_string());
        }
    }
    if event.dropped_partitions.len() > 1_000 {
        return Err("dropped_partitions exceeds maximum allowed count (1000)".to_string());
    }
    for part in &event.dropped_partitions {
        if part.is_empty()
            || part.len() > 128
            || !part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        {
            return Err("invalid partition name".to_string());
        }
    }
    Ok(())
}

/// Returns `true` when a cached query result's data watermark predates the
/// active retention cutoff and should be treated as stale.
pub fn is_stale_for_retention(data_timestamp_unix: u64, retention_cutoff_unix: Option<u64>) -> bool {
    match retention_cutoff_unix {
        Some(cutoff) => data_timestamp_unix < cutoff,
        None => false,
    }
}

/// Cache invalidation manager with pattern-based and retention-aware invalidation support
pub struct CacheInvalidator {
    cache_patterns: Arc<std::sync::RwLock<HashSet<String>>>,
    stats: Arc<std::sync::RwLock<std::collections::HashMap<String, (AtomicU64, AtomicU64)>>>,
    retention_epoch: Arc<AtomicU64>,
    invalidations: Arc<AtomicU64>,
}

impl CacheInvalidator {
    pub fn new() -> Self {
        Self {
            cache_patterns: Arc::new(std::sync::RwLock::new(HashSet::new())),
            stats: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
            retention_epoch: Arc::new(AtomicU64::new(0)),
            invalidations: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Current retention invalidation epoch (monotonically increasing).
    pub fn retention_epoch(&self) -> u64 {
        self.retention_epoch.load(Ordering::Relaxed)
    }

    /// Total number of key/flush invalidations performed.
    pub fn total_invalidations(&self) -> u64 {
        self.invalidations.load(Ordering::Relaxed)
    }

    /// Register a cache key pattern for tracking
    pub fn register_pattern(&self, pattern: String) {
        if let Ok(mut patterns) = self.cache_patterns.write() {
            patterns.insert(pattern);
        }
    }

    /// Invalidate all keys matching a pattern
    pub fn invalidate_pattern(&self, pattern: &str) -> Vec<String> {
        if let Ok(patterns) = self.cache_patterns.read() {
            patterns
                .iter()
                .filter(|p| p.starts_with(pattern))
                .cloned()
                .collect()
        } else {
            Vec::new()
        }
    }

    /// Collect and remove all tracked keys scoped to a specific tenant.
    /// Keys are considered scoped to `tenant_id` if they start with
    /// `"tenant:{tenant_id}:"` or contain `":tenant:{tenant_id}:"`.
    pub fn take_tenant_keys(&self, tenant_id: &str) -> Vec<String> {
        let prefix = format!("tenant:{tenant_id}:");
        let marker = format!(":tenant:{tenant_id}:");
        if let Ok(mut patterns) = self.cache_patterns.write() {
            let matched: Vec<String> = patterns
                .iter()
                .filter(|k| k.starts_with(&prefix) || k.contains(&marker))
                .cloned()
                .collect();
            for k in &matched {
                patterns.remove(k);
            }
            matched
        } else {
            Vec::new()
        }
    }

    /// Invalidate by trigger event
    pub fn invalidate_by_trigger(
        &self,
        trigger: InvalidationTrigger,
        affected_keys: Vec<String>,
    ) {
        let count = affected_keys.len() as u64;
        for key in affected_keys {
            if let Ok(mut patterns) = self.cache_patterns.write() {
                patterns.remove(&key);
            }
        }
        if matches!(
            trigger,
            InvalidationTrigger::RetentionPrune | InvalidationTrigger::RetentionPolicyChange
        ) {
            self.retention_epoch.fetch_add(1, Ordering::Relaxed);
        }
        if count > 0 {
            self.invalidations.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Perform retention-aware invalidation on a shared query-result cache.
    ///
    /// - If `event.tenant_id` is set, only keys belonging to that tenant are
    ///   evicted from `cache`, preserving isolation for all other tenants.
    /// - Otherwise (global prune / partition drop / policy change), all cached
    ///   query results are invalidated so no pruned data is served.
    /// - If no rows were pruned, no partitions were dropped, and the policy did
    ///   not change, this is a no-op.
    pub async fn invalidate_for_retention(
        &self,
        cache: &Cache<String, Value>,
        event: &RetentionInvalidationEvent,
    ) -> RetentionInvalidationResult {
        let should_invalidate =
            event.pruned_rows > 0 || !event.dropped_partitions.is_empty() || event.policy_changed;

        if !should_invalidate {
            return RetentionInvalidationResult {
                invalidated: false,
                invalidated_keys: 0,
                full_flush: false,
                retention_epoch: self.retention_epoch(),
                tenant_id: event.tenant_id.clone(),
            };
        }

        let new_epoch = self.retention_epoch.fetch_add(1, Ordering::Relaxed) + 1;

        if let Some(ref tenant_id) = event.tenant_id {
            let tenant_keys = self.take_tenant_keys(tenant_id.trim());
            let count = tenant_keys.len();
            for key in &tenant_keys {
                cache.invalidate(key).await;
            }
            if count > 0 {
                self.invalidations.fetch_add(count as u64, Ordering::Relaxed);
            }
            return RetentionInvalidationResult {
                invalidated: true,
                invalidated_keys: count,
                full_flush: false,
                retention_epoch: new_epoch,
                tenant_id: Some(tenant_id.trim().to_string()),
            };
        }

        let tracked_count = if let Ok(mut patterns) = self.cache_patterns.write() {
            let n = patterns.len();
            patterns.clear();
            n
        } else {
            0
        };
        let approx_entries = usize::try_from(cache.entry_count()).unwrap_or(usize::MAX);
        cache.invalidate_all();
        cache.run_pending_tasks().await;
        let invalidated_keys = tracked_count.max(approx_entries);
        self.invalidations
            .fetch_add(invalidated_keys.max(1) as u64, Ordering::Relaxed);

        RetentionInvalidationResult {
            invalidated: true,
            invalidated_keys,
            full_flush: true,
            retention_epoch: new_epoch,
            tenant_id: None,
        }
    }
}

impl Default for CacheInvalidator {
    fn default() -> Self {
        Self::new()
    }
}

/// Clamp a caller-supplied TTL to the allowed [MIN_TTL_SECS, MAX_TTL_SECS] range.
pub fn clamp_ttl(secs: u64) -> Duration {
    Duration::from_secs(secs.clamp(MIN_TTL_SECS, MAX_TTL_SECS))
}

/// Build the shared query-result cache.
pub fn build(ttl_secs: u64, max_capacity: u64) -> Arc<Cache<String, Value>> {
    Arc::new(
        Cache::builder()
            .max_capacity(max_capacity)
            .time_to_live(clamp_ttl(ttl_secs))
            .build(),
    )
}

/// Extract the low-cardinality query type label from a cache key.
/// Keys are formatted as "type:specifics" (e.g. "contract_event_counts:CABC…").
fn query_type_label(key: &str) -> &str {
    key.split(':').next().unwrap_or(key)
}

/// Check whether a cached entry is present and record a cache hit/miss metric.
/// Returns the cached value if found, otherwise returns `None`.
pub async fn get(cache: &Cache<String, Value>, key: &str) -> Option<Value> {
    let label = query_type_label(key);
    match cache.get(key).await {
        Some(v) => {
            crate::metrics::record_query_cache_hit(label);
            Some(v)
        }
        None => {
            crate::metrics::record_query_cache_miss(label);
            None
        }
    }
}

/// Insert a value and record the store metric.
pub async fn set(cache: &Cache<String, Value>, key: String, value: Value) {
    cache.insert(key, value).await;
}

/// Invalidate all keys matching a pattern (e.g., "contract_event_counts:*")
pub async fn invalidate_pattern(cache: &Cache<String, Value>, pattern: &str) {
    // Note: moka cache doesn't provide direct pattern matching.
    // For production, consider using redis or a custom invalidation layer.
    // This is a placeholder for the API contract.
    let _ = (cache, pattern);
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn clamp_ttl_min() {
        assert_eq!(clamp_ttl(0), Duration::from_secs(MIN_TTL_SECS));
        assert_eq!(clamp_ttl(MIN_TTL_SECS - 1), Duration::from_secs(MIN_TTL_SECS));
    }

    #[test]
    fn clamp_ttl_max() {
        assert_eq!(clamp_ttl(u64::MAX), Duration::from_secs(MAX_TTL_SECS));
        assert_eq!(clamp_ttl(MAX_TTL_SECS + 1), Duration::from_secs(MAX_TTL_SECS));
    }

    #[test]
    fn clamp_ttl_in_range() {
        assert_eq!(clamp_ttl(600), Duration::from_secs(600));
    }

    #[tokio::test]
    async fn build_and_retrieve() {
        let cache = build(DEFAULT_TTL_SECS, 10);
        cache.insert("k".to_string(), json!({"ok": true})).await;
        let v = cache.get("k").await.unwrap();
        assert_eq!(v["ok"], json!(true));
    }

    #[test]
    fn cache_stats_hit_rate() {
        let stats = CacheStats {
            hits: 75,
            misses: 25,
            invalidations: 0,
        };
        assert_eq!(stats.hit_rate(), 0.75);
    }

    #[test]
    fn cache_stats_no_hits() {
        let stats = CacheStats {
            hits: 0,
            misses: 10,
            invalidations: 0,
        };
        assert_eq!(stats.hit_rate(), 0.0);
    }

    #[test]
    fn cache_stats_no_data() {
        let stats = CacheStats {
            hits: 0,
            misses: 0,
            invalidations: 0,
        };
        assert_eq!(stats.hit_rate(), 0.0);
    }

    #[test]
    fn cache_invalidator_pattern_registration() {
        let invalidator = CacheInvalidator::new();
        invalidator.register_pattern("contract_event_counts:*".to_string());
        invalidator.register_pattern("event_aggregates:*".to_string());

        let patterns = invalidator.cache_patterns.read().unwrap();
        assert!(patterns.contains("contract_event_counts:*"));
        assert!(patterns.contains("event_aggregates:*"));
    }

    #[test]
    fn cache_invalidator_pattern_matching() {
        let invalidator = CacheInvalidator::new();
        invalidator.register_pattern("contract_event_counts:0xABC".to_string());
        invalidator.register_pattern("contract_event_counts:0xDEF".to_string());
        invalidator.register_pattern("event_aggregates:0xABC".to_string());

        let matched = invalidator.invalidate_pattern("contract_event_counts");
        assert_eq!(matched.len(), 2);
    }

    #[test]
    fn cache_invalidator_trigger_invalidation() {
        let invalidator = CacheInvalidator::new();
        invalidator.register_pattern("key1".to_string());
        invalidator.register_pattern("key2".to_string());

        invalidator.invalidate_by_trigger(
            InvalidationTrigger::EventIngestion,
            vec!["key1".to_string()],
        );

        let patterns = invalidator.cache_patterns.read().unwrap();
        assert!(!patterns.contains("key1"));
        assert!(patterns.contains("key2"));
    }

    #[tokio::test]
    async fn retention_invalidation_flushes_global_cache_on_prune() {
        let cache = build(DEFAULT_TTL_SECS, 100);
        let invalidator = CacheInvalidator::new();

        set(&cache, "contract_event_counts:CABC".to_string(), json!({"count": 5})).await;
        invalidator.register_pattern("contract_event_counts:CABC".to_string());
        cache.run_pending_tasks().await;

        let event = RetentionInvalidationEvent {
            retention_days: 30,
            pruned_rows: 42,
            dropped_partitions: vec![],
            policy_changed: false,
            cutoff_unix_secs: Some(1_700_000_000),
            tenant_id: None,
        };
        let res = invalidator.invalidate_for_retention(&cache, &event).await;
        assert!(res.invalidated);
        assert!(res.full_flush);
        assert_eq!(res.retention_epoch, 1);
        assert!(cache.get("contract_event_counts:CABC").await.is_none());
    }

    #[tokio::test]
    async fn retention_invalidation_preserves_tenant_isolation() {
        let cache = build(DEFAULT_TTL_SECS, 100);
        let invalidator = CacheInvalidator::new();

        let key_a = "tenant:acme:contract_event_counts:CABC".to_string();
        let key_b = "tenant:globex:contract_event_counts:CABC".to_string();
        set(&cache, key_a.clone(), json!({"tenant": "acme"})).await;
        set(&cache, key_b.clone(), json!({"tenant": "globex"})).await;
        invalidator.register_pattern(key_a.clone());
        invalidator.register_pattern(key_b.clone());
        cache.run_pending_tasks().await;

        let event = RetentionInvalidationEvent {
            retention_days: 7,
            pruned_rows: 10,
            dropped_partitions: vec![],
            policy_changed: false,
            cutoff_unix_secs: None,
            tenant_id: Some("acme".to_string()),
        };
        let res = invalidator.invalidate_for_retention(&cache, &event).await;
        assert!(res.invalidated);
        assert!(!res.full_flush);
        assert_eq!(res.invalidated_keys, 1);
        assert_eq!(res.tenant_id.as_deref(), Some("acme"));
        assert!(cache.get(&key_a).await.is_none());
        assert!(cache.get(&key_b).await.is_some());
    }

    #[tokio::test]
    async fn retention_invalidation_noop_when_nothing_changed() {
        let cache = build(DEFAULT_TTL_SECS, 100);
        let invalidator = CacheInvalidator::new();
        set(&cache, "k".to_string(), json!({"v": 1})).await;

        let event = RetentionInvalidationEvent {
            retention_days: 30,
            pruned_rows: 0,
            dropped_partitions: vec![],
            policy_changed: false,
            cutoff_unix_secs: None,
            tenant_id: None,
        };
        let res = invalidator.invalidate_for_retention(&cache, &event).await;
        assert!(!res.invalidated);
        assert_eq!(res.retention_epoch, 0);
        assert!(cache.get("k").await.is_some());
    }

    #[test]
    fn validate_retention_event_rejects_untrusted_inputs() {
        let bad_tenant = RetentionInvalidationEvent {
            retention_days: 30,
            pruned_rows: 1,
            dropped_partitions: vec![],
            policy_changed: false,
            cutoff_unix_secs: None,
            tenant_id: Some("acme; DROP TABLE events".to_string()),
        };
        assert!(validate_retention_event(&bad_tenant).is_err());

        let bad_partition = RetentionInvalidationEvent {
            retention_days: 30,
            pruned_rows: 0,
            dropped_partitions: vec!["events_2025; --".to_string()],
            policy_changed: false,
            cutoff_unix_secs: None,
            tenant_id: None,
        };
        assert!(validate_retention_event(&bad_partition).is_err());
    }

    #[test]
    fn stale_for_retention_boundary() {
        assert!(is_stale_for_retention(999, Some(1000)));
        assert!(!is_stale_for_retention(1000, Some(1000)));
        assert!(!is_stale_for_retention(500, None));
    }
}
