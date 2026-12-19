//! Maps SorobanPulse event fields to warehouse-native column types.

#[derive(Debug, Clone)]
pub struct WarehouseColumn {
    pub name: String,
    pub bigquery_type: &'static str,
    pub snowflake_type: &'static str,
    pub nullable: bool,
}

fn col(name: &str, bq: &'static str, sf: &'static str, nullable: bool) -> WarehouseColumn {
    WarehouseColumn {
        name: name.to_string(),
        bigquery_type: bq,
        snowflake_type: sf,
        nullable,
    }
}

/// Canonical column list for the `events` table, shared by both warehouses.
pub fn event_columns() -> Vec<WarehouseColumn> {
    vec![
        col("event_id", "STRING", "VARCHAR", false),
        col("ledger_sequence", "INT64", "NUMBER", false),
        col("contract_id", "STRING", "VARCHAR", false),
        col("event_type", "STRING", "VARCHAR", false),
        col("topics", "JSON", "VARIANT", true),
        col("payload", "JSON", "VARIANT", true),
        col("ingested_at", "TIMESTAMP", "TIMESTAMP_NTZ", false),
        col("tx_hash", "STRING", "VARCHAR", false),
    ]
}

pub fn event_schema_bigquery() -> serde_json::Value {
    let fields: Vec<serde_json::Value> = event_columns()
        .into_iter()
        .map(|c| {
            serde_json::json!({
                "name": c.name,
                "type": c.bigquery_type,
                "mode": if c.nullable { "NULLABLE" } else { "REQUIRED" },
            })
        })
        .collect();
    serde_json::json!({ "fields": fields })
}

pub fn event_schema_snowflake() -> Vec<WarehouseColumn> {
    event_columns()
}

/// Canonical column list for the `contract_metadata_history` table, shared by
/// BigQuery and Snowflake warehouse exports (#1766).
pub fn contract_metadata_history_columns() -> Vec<WarehouseColumn> {
    vec![
        col("id", "INT64", "NUMBER", false),
        col("contract_id", "STRING", "VARCHAR", false),
        col("tenant_id", "STRING", "VARCHAR", true),
        col("version", "INT64", "NUMBER", false),
        col("action", "STRING", "VARCHAR", false),
        col("source", "STRING", "VARCHAR", false),
        col("actor", "STRING", "VARCHAR", true),
        col("reason", "STRING", "VARCHAR", true),
        col("changed_fields", "JSON", "VARIANT", false),
        col("previous_snapshot", "JSON", "VARIANT", true),
        col("new_snapshot", "JSON", "VARIANT", true),
        col("changed_at", "TIMESTAMP", "TIMESTAMP_NTZ", false),
    ]
}

/// BigQuery schema descriptor for `contract_metadata_history` exports.
pub fn contract_metadata_history_schema_bigquery() -> serde_json::Value {
    let fields: Vec<serde_json::Value> = contract_metadata_history_columns()
        .into_iter()
        .map(|c| {
            serde_json::json!({
                "name": c.name,
                "type": c.bigquery_type,
                "mode": if c.nullable { "NULLABLE" } else { "REQUIRED" },
            })
        })
        .collect();
    serde_json::json!({ "fields": fields })
}

/// Snowflake schema descriptor for `contract_metadata_history` exports.
pub fn contract_metadata_history_schema_snowflake() -> Vec<WarehouseColumn> {
    contract_metadata_history_columns()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metadata_history_warehouse_schema_includes_provenance_columns() {
        let cols = contract_metadata_history_columns();
        let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        assert!(names.contains(&"contract_id"));
        assert!(names.contains(&"tenant_id"));
        assert!(names.contains(&"version"));
        assert!(names.contains(&"action"));
        assert!(names.contains(&"source"));
        assert!(names.contains(&"actor"));
        assert!(names.contains(&"changed_fields"));
        assert!(names.contains(&"changed_at"));

        let bq = contract_metadata_history_schema_bigquery();
        assert_eq!(bq["fields"].as_array().unwrap().len(), cols.len());
        assert_eq!(contract_metadata_history_schema_snowflake().len(), cols.len());
    }
}
