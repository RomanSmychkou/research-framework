-- Quant pipeline schema (crypto_db). Runs on first ClickHouse start (empty volume).
-- Source of truth: ../init.sql — keep both files in sync.

CREATE DATABASE IF NOT EXISTS crypto_db;

USE crypto_db;


-- =============================================================================
-- Spot trades (upload stage)
-- =============================================================================
CREATE TABLE IF NOT EXISTS crypto_db.spot_trades (
    exchange_ts DateTime64(6, 'UTC') CODEC(Delta, ZSTD(3)),
    symbol LowCardinality(String),
    price Float64 CODEC(Gorilla, ZSTD(3)),
    quantity Float64 CODEC(Gorilla, ZSTD(3)),
    side Enum8('buy' = 1, 'sell' = 2)
) ENGINE = MergeTree()
ORDER BY (symbol, exchange_ts)
PARTITION BY toYYYYMM(exchange_ts)
SETTINGS index_granularity = 8192;

-- =============================================================================
-- Order book (upload stage)
-- =============================================================================
CREATE TABLE IF NOT EXISTS crypto_db.spot_orderbook (
    topic LowCardinality(String),
    update_type Enum8('snapshot' = 1, 'delta' = 2),
    exchange_ts DateTime64(6, 'UTC') CODEC(Delta, ZSTD(3)), --ts
    
     -- cts это время matching engine. для меня некритична      ИГНОРИРУЕМ
    update_id Int64, -- u       IF U=1 THEN THIS IS SNAPSHOT. PARITY: IF U=1 THEN THIS TYPE==SNAPSHOT ELSE RAISE ERROR
    sequence_number Int64, -- seq     ЭТО ПОРЯДКОВЫЙ НОМЕР ПАКЕТА. Использовать для дедупа

    asks Array(Tuple(price Float64, volume Float64)) CODEC(Gorilla, ZSTD(3)),
    bids Array(Tuple(price Float64, volume Float64)) CODEC(Gorilla, ZSTD(3)),
) ENGINE = MergeTree()
ORDER BY (topic, exchange_ts)
PARTITION BY toYYYYMM(exchange_ts)
SETTINGS index_granularity = 8192;

CREATE TABLE IF NOT EXISTS crypto_db.entities_kv (
    symbol LowCardinality(String),
    exchange_ts DateTime64(6, 'UTC') CODEC(Delta, ZSTD(3)),

    filled_expression_hash LowCardinality(FixedString(64)), -- as foreign key to filled_expressions[filled_expression_hash]
    entity_value Float64 CODEC(Gorilla, ZSTD(3)),

    git_hash LowCardinality(FixedString(40)) DEFAULT '0000000000000000000000000000000000000000' CODEC(ZSTD(3))
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(exchange_ts)
ORDER BY (filled_expression_hash, exchange_ts)--symbol, ...
SETTINGS index_granularity = 8192;

-- =============================================================================
-- Schema fingerprint (used by docker healthcheck)
-- =============================================================================
CREATE TABLE IF NOT EXISTS crypto_db.schema_fingerprint (
    applied_at DateTime DEFAULT now(),
    schema_hash UInt64
) ENGINE = MergeTree()
ORDER BY applied_at;

INSERT INTO crypto_db.schema_fingerprint (schema_hash)
SELECT cityHash64(
    arrayStringConcat(
        groupArray(
            concat(table, ':', name, ':', type, ':', toString(position))
        ),
        '|'
    )
)
FROM (
    SELECT
        table,
        name,
        type,
        position
    FROM system.columns
    WHERE database = 'crypto_db'
      AND table != 'schema_fingerprint'
    ORDER BY table, position
);
