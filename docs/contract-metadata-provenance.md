# Contract Metadata Provenance & Change History

SorobanPulse tracks provenance and immutable revision history for every contract metadata mutation (`contract_metadata` and `contract_metadata_history`).

## Endpoints

### `GET /v1/contracts/{contract_id}/metadata/provenance`

Returns current provenance metadata for a contract's registered label, including its `source`, sanitized `updated_by` actor, monotonic `version`, total `revision_count`, and latest revision action/timestamp.

- Canonicalizes `contract_id` (trimmed and upper-cased) before lookup.
- Enforces tenant isolation via the request's tenant context when multi-tenancy is enabled.
- Returns `404 Not Found` when no metadata is registered for the contract (or tenant).

### `GET /v1/contracts/{contract_id}/metadata/history`

Returns paginated, reverse-chronological revision history for a contract's metadata.

Query parameters:
- `limit` (optional, default `20`, minimum `1`, capped by `CONTRACT_METADATA_HISTORY_MAX_PAGE_SIZE`)
- `offset` (optional, default `0`, minimum `0`)
- `action` (optional): one of `created`, `updated`, `deleted`, `imported`
- `source` (optional): one of `manual`, `bulk_import`, `onchain`, `verified_registry`, `api`

Each history record includes `version`, `action`, `source`, sanitized `actor`, optional `reason`, `changed_fields`, `previous_snapshot`, `new_snapshot`, and `changed_at`.

## Security & Secret Hygiene

- Actor attribution is read only from non-secret headers (`X-Actor` or `X-Operator-Id`). `Authorization`, `X-Api-Key`, and cookie headers are never inspected or stored.
- Credential-like actor values (e.g., `Bearer ...`, `sk_...`, `api_key=...`) are automatically redacted to `"redacted-credential"`.
- Untrusted `source`, `action`, and `reason` inputs are validated and rejected with `400 Bad Request` without echoing raw untrusted values.

## Configuration

| Environment Variable | Default | Bounds | Description |
|---------------------|---------|--------|-------------|
| `CONTRACT_METADATA_HISTORY_MAX_PAGE_SIZE` | `100` | `1..=500` | Maximum history entries returned per page |
| `CONTRACT_METADATA_HISTORY_RETENTION_DAYS` | `365` | `1..=3650` | Retention window for metadata history records |

## Warehouse Export Schema

`src/warehouse/schema_mapping.rs` exposes `contract_metadata_history_columns()`, `contract_metadata_history_schema_bigquery()`, and `contract_metadata_history_schema_snowflake()` so metadata provenance and change history can be exported to BigQuery and Snowflake with consistent column types.
