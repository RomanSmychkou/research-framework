-- Quant pipeline schema for PostgreSQL.
-- Init scripts in this directory run once on an empty PostgreSQL volume.

CREATE SCHEMA IF NOT EXISTS crypto_db;
SET search_path TO crypto_db, public;

CREATE TYPE process_type AS ENUM ('feature_screening', 'chunk_marking');
CREATE TYPE chunk_type AS ENUM ('united', 'manual');
CREATE TYPE chunk_subtype AS ENUM ('train', 'validation', 'test');
CREATE TYPE role AS ENUM ('feature', 'target', 'secondary');

-- =============================================================================
-- Feature catalog + key-value
-- =============================================================================
CREATE TABLE IF NOT EXISTS unfilled_expressions (
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT now(),
    expression_function TEXT NOT NULL,
    required_context_keys TEXT[] NOT NULL,
    unfilled_expression_hash VARCHAR(64) NOT NULL DEFAULT repeat('0', 64),
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE UNIQUE INDEX IF NOT EXISTS unfilled_expressions_expression_hash_idx
    ON unfilled_expressions (unfilled_expression_hash);

CREATE TABLE IF NOT EXISTS filled_expressions (
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT now(),
    unfilled_expression_hash VARCHAR(64) NOT NULL,
    parent_hashes VARCHAR(64)[] NOT NULL DEFAULT '{}',
    role role NOT NULL,
    expression_context TEXT NOT NULL,
    filled_expression_hash VARCHAR(64) NOT NULL DEFAULT repeat('0', 64),
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS filled_expressions_lookup_idx
    ON filled_expressions (unfilled_expression_hash, role, filled_expression_hash);

CREATE TABLE IF NOT EXISTS entities_kv (
    symbol TEXT NOT NULL,
    exchange_ts TIMESTAMPTZ(6) NOT NULL,
    filled_expression_hash VARCHAR(64) NOT NULL,
    entity_value DOUBLE PRECISION NOT NULL,
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS entities_kv_lookup_idx
    ON entities_kv (symbol, filled_expression_hash, exchange_ts);

-- =============================================================================
-- Process executions and configurations
-- =============================================================================
CREATE TABLE IF NOT EXISTS process_executions (
    created_at TIMESTAMPTZ(6) NOT NULL,
    symbol TEXT NOT NULL,
    process_type process_type NOT NULL,
    process_hash VARCHAR(64) NOT NULL,
    config_hash VARCHAR(64) NOT NULL,
    result_hash VARCHAR(64) NOT NULL,
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS process_executions_type_idx
    ON process_executions (process_type);
CREATE INDEX IF NOT EXISTS process_executions_lookup_idx
    ON process_executions (process_hash, created_at);

CREATE TABLE IF NOT EXISTS process_configs (
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT now(),
    process_type process_type NOT NULL,
    config_hash VARCHAR(64) NOT NULL,
    config_serialized TEXT NOT NULL,
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS process_configs_hash_idx
    ON process_configs (config_hash);
CREATE INDEX IF NOT EXISTS process_configs_lookup_idx
    ON process_configs (process_type, created_at);

-- =============================================================================
-- Chunks
-- =============================================================================
CREATE TABLE IF NOT EXISTS chunks_instances (
    symbol TEXT NOT NULL,
    created_at TIMESTAMPTZ(6) NOT NULL,
    chunk_description TEXT NOT NULL,
    chunk_type chunk_type NOT NULL,
    chunk_subtype chunk_subtype NOT NULL,
    chunk_start TIMESTAMPTZ(6) NOT NULL,
    chunk_end TIMESTAMPTZ(6) NOT NULL,
    chunk_hash VARCHAR(64) NOT NULL,
    result_hash VARCHAR(64) NOT NULL,
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS chunks_instances_lookup_idx
    ON chunks_instances (symbol, created_at);

CREATE TABLE IF NOT EXISTS trimmed_chunks (
    symbol TEXT NOT NULL,
    created_at TIMESTAMPTZ(6) NOT NULL DEFAULT now(),
    original_start TIMESTAMPTZ(6) NOT NULL,
    original_end TIMESTAMPTZ(6) NOT NULL,
    trimmed_start TIMESTAMPTZ(6) NOT NULL,
    trimmed_end TIMESTAMPTZ(6) NOT NULL,
    purge_seconds INTEGER NOT NULL DEFAULT 0 CHECK (purge_seconds >= 0),
    embargo_seconds INTEGER NOT NULL DEFAULT 0 CHECK (embargo_seconds >= 0),
    buffer_gap_seconds INTEGER NOT NULL DEFAULT 0 CHECK (buffer_gap_seconds >= 0),
    entities_with_self_metrics VARCHAR(64)[] NOT NULL DEFAULT '{}',
    entities_with_pair_metrics VARCHAR(64)[][] NOT NULL DEFAULT '{}',
    original_chunk_hash VARCHAR(64) NOT NULL,
    trimmed_chunk_hash VARCHAR(64) NOT NULL,
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS trimmed_chunks_lookup_idx
    ON trimmed_chunks (symbol, original_chunk_hash, created_at);

CREATE TABLE IF NOT EXISTS metrics_instances (
    screening_hash VARCHAR(64) NOT NULL,
    created_at TIMESTAMPTZ(6) NOT NULL,
    symbol TEXT NOT NULL,
    bounded_chunk_hash VARCHAR(64) NOT NULL,
    filled_expression_hash VARCHAR(64) NOT NULL,
    instance_value DOUBLE PRECISION NOT NULL,
    instance_hash VARCHAR(64) NOT NULL,
    git_hash VARCHAR(40) NOT NULL DEFAULT repeat('0', 40)
);
CREATE INDEX IF NOT EXISTS metrics_instances_lookup_idx
    ON metrics_instances (symbol, screening_hash, bounded_chunk_hash, instance_hash);

-- =============================================================================
-- Schema fingerprint (used by docker healthcheck)
-- =============================================================================
CREATE TABLE IF NOT EXISTS schema_fingerprint (
    applied_at TIMESTAMPTZ(6) NOT NULL DEFAULT now(),
    schema_hash TEXT NOT NULL
);

INSERT INTO schema_fingerprint (schema_hash)
SELECT md5(
    string_agg(
        table_name || ':' || column_name || ':' || data_type || ':' ||
        ordinal_position::TEXT,
        '|' ORDER BY table_name, ordinal_position
    )
)
FROM information_schema.columns
WHERE table_schema = 'crypto_db'
  AND table_name <> 'schema_fingerprint';
