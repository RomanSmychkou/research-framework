# Extractor Parquet scheme

The only active physical root is:

```text
data_storage/parquet_files/
```

Destination metadata composes the final path:

```text
data_storage/parquet_files/
  result_hash={result_hash}/
    chunk_subtype={chunk_subtype}/
      chunk_hash={chunk_hash}/
        ob.parquet
        pt.parquet
```

`scheme.rs` contains physical payload schemas and row-group settings. It must
not contain fake Hive templates with unresolved `{topic}`, `{symbol}` or
`{YYYYMM}` values. Those values are data or chunk destination metadata and are
handled by the destination layer.

`symbol` is payload data encoded as `dictionary<int8, utf8>`. For OB,
`topic` remains payload data and does not select a directory. The old
time-oriented `spot_ob` / `spot_pt` layouts are legacy documentation only and
must not be emitted by extractor entrypoints.
