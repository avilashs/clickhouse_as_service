-- ADR-0009: rotation of object clusters' store credentials
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS object_key_generation bigint NOT NULL DEFAULT 0;
ALTER TABLE clusters ADD COLUMN IF NOT EXISTS object_key_rotated_at timestamptz;
