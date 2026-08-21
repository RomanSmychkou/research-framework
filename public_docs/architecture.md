# Research framework: architecture overview

## Purpose

This project is a personal research and data-engineering framework for preparing
market-microstructure datasets. It combines Python orchestration with
ClickHouse and PostgreSQL storage, columnar Parquet artifacts, and Polars-based
feature processing.

The project is designed around reproducible processing of historical market
data, explicit experiment boundaries, and protection against temporal leakage.

## Data flow

```text
raw market files
    -> ClickHouse ingestion
    -> chunk marking
    -> purge / embargo boundaries
    -> feature and target computation
    -> Parquet extraction
```

Metadata and process state are kept separately:

```text
ClickHouse  -> raw data and computed entity values
PostgreSQL  -> expressions, configurations, executions, chunks and metrics
Parquet     -> immutable experiment datasets
```

## Main building blocks

- **Ingestion** — uploads public trades and order-book history into ClickHouse.
- **Declarative expressions** — describes features and targets as data with
  explicit context and dependencies.
- **Dependency validation** — checks parent expressions and builds a
  deterministic computation order.
- **Chunk marking** — divides a time window into reproducible chunks and
  train/validation/test slices.
- **Horizon trimming** — applies purge and embargo windows before computation.
- **Feature computation** — processes data in row-count batches to limit memory
  pressure.
- **Parquet extraction** — writes chunk-oriented experiment artifacts.

## Reproducibility mechanisms

- configuration and execution hashes;
- Git hash recorded with persisted results;
- stable chunk and expression hashes;
- explicit UTC time boundaries;
- separate storage for source data, metadata and experiment artifacts;
- tests for SQL parameters, schema contracts, chunk boundaries and key
  processing paths.

## Active Parquet layout

```text
data_storage/parquet_files/
  result_hash={result_hash}/
    chunk_subtype={train|validation|test}/
      chunk_hash={chunk_hash}/
        {source}.parquet
```

The layout makes a marked chunk the addressable unit of an experiment. It keeps
train/validation/test data physically separate and allows a result to be
identified by its marking session and chunk hash.

## Current status

Implemented parts include historical ingestion, ClickHouse/PostgreSQL schemas,
chunk marking, purge/embargo trimming, declarative expression validation,
row-count batching and Parquet extraction.

The project remains in active development. Feature self-metrics, result formats,
and business-level evaluation views are being refined.
