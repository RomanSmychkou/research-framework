# Active Parquet data layout

## Status

The active experiment-artifact layout is chunk-oriented. It is shared by
order-book (`ob`), public-trade (`pt`) and computed-entity (`entities`) data.

Raw files remain an ingestion source. They are not the canonical layout for
experiment results.

## Raw ingest layout

`scripts/download_bybit_history.py` fetches Bybit dumps into this repository
and writes a flat layout. External parser checkouts are not used.

```text
data_storage/raw_history/
  spot_pt/
    BTCUSDT_2025-08-21.csv.gz          # day:   SYMBOL_YYYY-MM-DD.csv.gz
    BTCUSDT-2025-08.csv.gz             # month: SYMBOL-YYYY-MM.csv.gz
  spot_ob/
    2025-08-21_BTCUSDT_ob200.data.zip  # YYYY-MM-DD_SYMBOL_obN.data.zip
```

The default demonstration window is 2025-08-21 through 2025-08-25 inclusive.

## Directory structure

```text
data_storage/parquet_files/
  result_hash={result_hash}/
    chunk_subtype={train|validation|test}/
      chunk_hash={chunk_hash}/
        ob.parquet
        pt.parquet
        entities.parquet
```

### Path components

- `result_hash` identifies the chunk-marking result;
- `chunk_subtype` separates train, validation and test data;
- `chunk_hash` identifies one reproducible time interval;
- the file name identifies the source or computed entity layer.

The chunk is the unit of extraction and reading. A consumer can address one
experiment slice without scanning the entire symbol history.

## Payload contracts

### Public trades

```text
exchange_ts   timestamp[us, UTC]
price         float64
quantity      float64
side          dictionary<int8, utf8>
symbol        payload column
```

### Order book

```text
exchange_ts      timestamp[us, UTC]
update_type      dictionary<int8, utf8>
update_id        int64
sequence_number  int64
asks             list<struct<price: float64, volume: float64>>
bids             list<struct<price: float64, volume: float64>>
symbol           payload column
```

For order-book data, `topic` remains a payload attribute. It is not used as a
canonical directory key.

## File invariants

- timestamps are UTC;
- rows are ordered by `exchange_ts`;
- schema and metadata are stable within one source layer;
- row groups should not cross chunk boundaries when practical;
- files are written through a temporary path and published atomically;
- chunk metadata must be checked against the corresponding manifest or hash.

## Publish checks

Before an artifact is considered complete, the pipeline should verify:

1. schema fingerprint;
2. symbol and allowed order-book topics;
3. timestamp bounds;
4. absence of rows outside the chunk interval;
5. row count and null counts;
6. chunk hash and manifest consistency;
7. absence of duplicate boundary rows;
8. successful atomic publish.
