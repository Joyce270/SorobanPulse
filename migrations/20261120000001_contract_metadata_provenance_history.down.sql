-- Rollback contract metadata provenance and change history (#1766)

DROP INDEX IF EXISTS idx_contract_metadata_history_tenant_contract;
DROP INDEX IF EXISTS idx_contract_metadata_history_contract_changed;
DROP INDEX IF EXISTS idx_contract_metadata_tenant;

DROP TABLE IF EXISTS contract_metadata_history;

ALTER TABLE contract_metadata
    DROP COLUMN IF EXISTS version,
    DROP COLUMN IF EXISTS tenant_id,
    DROP COLUMN IF EXISTS updated_by,
    DROP COLUMN IF EXISTS source;
