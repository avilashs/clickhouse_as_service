-- ADR-0009: what a cell offers for each storage backend (SSD and NVMe StorageClasses, object store).
ALTER TABLE cells ADD COLUMN IF NOT EXISTS storage jsonb NOT NULL DEFAULT '{}';
