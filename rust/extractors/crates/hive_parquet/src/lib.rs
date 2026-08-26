//! Shared helpers for raw → Hive-style Parquet extract CLIs.
//!
//! Path layout: `SCHEME.md`. Payload knobs: `scheme.rs`.

mod arrow_util;
mod env;
mod ob_fast_write;
mod paths;
mod requested_file;
mod scheme;
mod sink;
mod time_window;
mod yyyymm;

pub use arrow_util::{
    column_is_sorted_ascending, constant_dictionary_array, constant_dictionary_array_i8,
    dictionary_from_codes, dictionary_from_codes_owned, list_struct_f64_from_flat,
    list_struct_f64_from_flat_owned, ms_to_utc_us_array, ms_to_utc_us_array_owned, prepare_table,
    SIDE_LABELS, UPDATE_TYPE_LABELS,
};
pub use env::{
    default_extract_workers, default_ob_extract_workers, discover_repo_root, load_dotenv,
    print_run_config, resolve_project_path,
};
pub use paths::{
    hive_partition_dir, remove_source_outputs, requested_file_parquet_path,
    source_already_extracted, source_parquet_path,
};
pub use scheme::{
    spot_orderbook_schema, spot_trades_schema, PARQUET_ROOT,
    SPOT_ORDERBOOK_ROWS_PER_GROUP, SPOT_ORDERBOOK_SORT_BY,
    SPOT_TRADES_ROWS_PER_GROUP, SPOT_TRADES_SORT_BY, ZSTD_LEVEL,
};
pub use ob_fast_write::{
    concat_parquet_bytes, write_ob_record_batch_bytes, write_ob_row_group_bytes,
    write_ob_row_group_bytes_ex, write_ob_row_group_file, ObFlatCols,
};
pub use sink::{
    concat_parquet_files, finalize_parquet_shards, inflate_gzip_file_libdeflate,
    inflate_zip_member_libdeflate, merge_parquet_shards, unique_staging_path,
    write_single_row_group_file, ParquetSink,
};
pub use requested_file::{coalesce_requested_files, RequestedFile};
pub use time_window::{
    parse_cli_bound_ms, utc_day_range_ms, utc_month_range_ms, TimeWindow, TsFilter,
};
pub use yyyymm::{yyyymm_from_ms, yyyymm_u32_from_ms, YyyymmCursor, YyyymmCursorU32};
