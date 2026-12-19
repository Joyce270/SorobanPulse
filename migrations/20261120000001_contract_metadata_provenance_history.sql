-- Contract metadata provenance and change history (#1766)

ALTER TABLE contract_metadata
    ADD COLUMN IF NOT EXISTS source TEXT NOT NULL DEFAULT 'manual',
    ADD COLUMN IF NOT EXISTS updated_by TEXT,
    ADD COLUMN IF NOT EXISTS tenant_id TEXT,
    ADD COLUMN IF NOT EXISTS version BIGINT NOT NULL DEFAULT 1;

CREATE TABLE IF NOT EXISTS contract_metadata_history (
    id                 BIGSERIAL PRIMARY KEY,
    contract_id        TEXT NOT NULL,
    tenant_id          TEXT,
    version            BIGINT NOT NULL,
    action             TEXT NOT NULL CHECK (action IN ('created', 'updated', 'deleted', 'imported')),
    source             TEXT NOT NULL DEFAULT 'manual',
    actor              TEXT,
    reason             TEXT,
    previous_snapshot  JSONB,
    new_snapshot       JSONB,
    changed_fields     TEXT[] NOT NULL DEFAULT '{}',
    changed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_contract_metadata_tenant
    ON contract_metadata (tenant_id, contract_id);

CREATE INDEX IF NOT EXISTS idx_contract_metadata_history_contract_changed
    ON contract_metadata_history (contract_id, changed_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_contract_metadata_history_tenant_contract
    ON contract_metadata_history (tenant_id, contract_id, changed_at DESC, id DESC);
