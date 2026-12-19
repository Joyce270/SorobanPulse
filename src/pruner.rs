use sqlx::{PgPool, Row};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::interval;
use tracing::{error, info};

/// Optional cache hooks notified whenever retention pruning deletes rows or
/// drops partitions (Issue #1763).
#[derive(Clone, Default)]
pub struct RetentionCacheHooks {
    pub query_result_cache: Option<Arc<moka::future::Cache<String, serde_json::Value>>>,
    pub cache_invalidator: Option<Arc<crate::query_cache::CacheInvalidator>>,
    pub query_plan_cache: Option<Arc<crate::query_plan_cache::QueryPlanCache>>,
    pub invalidate_result_cache: bool,
    pub invalidate_plan_cache: bool,
}

impl RetentionCacheHooks {
    /// Trigger retention-aware invalidation on configured caches.
    pub async fn notify(
        &self,
        retention_days: u64,
        pruned_rows: u64,
        dropped_partitions: &[String],
        cutoff_unix_secs: Option<u64>,
    ) {
        if pruned_rows == 0 && dropped_partitions.is_empty() {
            return;
        }
        if self.invalidate_result_cache {
            if let Some(ref result_cache) = self.query_result_cache {
                let event = crate::query_cache::RetentionInvalidationEvent {
                    retention_days,
                    pruned_rows,
                    dropped_partitions: dropped_partitions.to_vec(),
                    policy_changed: false,
                    cutoff_unix_secs,
                    tenant_id: None,
                };
                if let Some(ref invalidator) = self.cache_invalidator {
                    invalidator.invalidate_for_retention(result_cache, &event).await;
                } else {
                    let temp = crate::query_cache::CacheInvalidator::new();
                    temp.invalidate_for_retention(result_cache, &event).await;
                }
            }
        }
        if self.invalidate_plan_cache {
            if let Some(ref plan_cache) = self.query_plan_cache {
                plan_cache
                    .invalidate_for_retention(retention_days, dropped_partitions, pruned_rows, false)
                    .await;
            }
        }
    }
}

pub fn start_pruning_task(
    pool: PgPool,
    retention_days: u64,
    pruning_interval_hours: u64,
    shutdown_rx: tokio::sync::watch::Receiver<bool>,
) {
    start_pruning_task_with_caches(
        pool,
        retention_days,
        pruning_interval_hours,
        shutdown_rx,
        RetentionCacheHooks::default(),
    );
}

/// Start the background retention pruning task with optional cache invalidation
/// hooks so query-result and query-plan caches are invalidated when rows are
/// pruned or partitions are dropped (Issue #1763).
pub fn start_pruning_task_with_caches(
    pool: PgPool,
    retention_days: u64,
    pruning_interval_hours: u64,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
    cache_hooks: RetentionCacheHooks,
) {
    if retention_days == 0 {
        info!("Event pruning disabled (RETENTION_DAYS=0)");
        return;
    }

    tokio::spawn(async move {
        let mut ticker = interval(Duration::from_secs(pruning_interval_hours * 3600));
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let cutoff_unix = u64::try_from(
                        (chrono::Utc::now() - chrono::Duration::days(retention_days as i64)).timestamp()
                    ).ok();
                    let pruned_rows = match prune_old_events(&pool, retention_days).await {
                        Ok(n) => n,
                        Err(e) => {
                            error!("Pruning task failed: {}", e);
                            0
                        }
                    };
                    // Also run partition pruning on the same schedule
                    let dropped_partitions = match prune_old_partitions(&pool, retention_days).await {
                        Ok(parts) => parts,
                        Err(e) => {
                            error!("Partition pruning task failed: {}", e);
                            Vec::new()
                        }
                    };
                    cache_hooks
                        .notify(retention_days, pruned_rows, &dropped_partitions, cutoff_unix)
                        .await;
                }
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        info!("Pruning task shutting down");
                        break;
                    }
                }
            }
        }
    });
}

async fn prune_old_events(pool: &PgPool, retention_days: u64) -> Result<u64, Box<dyn std::error::Error>> {
    let cutoff_date = chrono::Utc::now() - chrono::Duration::days(retention_days as i64);

    let result = sqlx::query(
        "DELETE FROM events WHERE created_at < $1"
    )
    .bind(cutoff_date)
    .execute(pool)
    .await?;

    let deleted_count = result.rows_affected();
    if deleted_count > 0 {
        info!("Pruned {} events older than {} days", deleted_count, retention_days);
        crate::metrics::increment_events_pruned(deleted_count);

        // Reclaim space
        sqlx::query("VACUUM ANALYZE events")
            .execute(pool)
            .await?;
    }

    Ok(deleted_count)
}

/// Drop old partitions based on retention policy
/// retention_days is converted to months (retention_days / 30)
async fn prune_old_partitions(pool: &PgPool, retention_days: u64) -> Result<Vec<String>, Box<dyn std::error::Error>> {
    let retention_months = std::cmp::max(1, retention_days / 30) as i32;
    let mut dropped_names = Vec::new();
    
    // Call the drop_old_partitions function with dry_run=false
    let rows = sqlx::query(
        "SELECT partition_name, dropped, reason FROM drop_old_partitions($1, false)"
    )
    .bind(retention_months)
    .fetch_all(pool)
    .await?;

    for row in rows {
        let partition_name: String = row.get("partition_name");
        let dropped: bool = row.get("dropped");
        let reason: String = row.get("reason");

        if dropped {
            info!("Dropped partition: {} ({})", partition_name, reason);
            crate::metrics::record_partition_dropped(&partition_name);
            dropped_names.push(partition_name);
        } else {
            info!("Partition {} status: {}", partition_name, reason);
        }
    }

    Ok(dropped_names)
}
