//! Schema and row-group knobs.
//!
//! The canonical output layout is documented in `SCHEME.md` beside this crate.
//! Path composition is performed by the extractor destination layer; this
//! module contains only the physical root and payload schema.

use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use std::sync::Arc;

/// Fast lake write: zstd level 1 (throughput). Raise if storage size dominates.
pub const ZSTD_LEVEL: i32 = 1;
pub const PARQUET_ROOT: &str = "./data_storage/parquet_files";

pub const SPOT_TRADES_SORT_BY: &[&str] = &["exchange_ts"];
pub const SPOT_TRADES_ROWS_PER_GROUP: usize = 1_000_000;

pub const SPOT_ORDERBOOK_SORT_BY: &[&str] = &["exchange_ts"];
/// Smaller than trades: nested asks/bids make 1M-row groups heavy for feature reads.
pub const SPOT_ORDERBOOK_ROWS_PER_GROUP: usize = 250_000;

fn ts_utc_us() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}

fn lc_string() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
}

fn symbol_dict() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
}

fn side_dict() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
}

fn update_type_dict() -> DataType {
    DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8))
}

fn ob_levels() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(arrow::datatypes::Fields::from(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("volume", DataType::Float64, true),
        ])),
        true,
    )))
}

pub fn spot_trades_schema() -> Schema {
    Schema::new(vec![
        Field::new("exchange_ts", ts_utc_us(), true),
        Field::new("symbol", symbol_dict(), true),
        Field::new("price", DataType::Float64, true),
        Field::new("quantity", DataType::Float64, true),
        Field::new("side", side_dict(), true),
    ])
}

pub fn spot_orderbook_schema() -> Schema {
    Schema::new(vec![
        Field::new("topic", lc_string(), true),
        Field::new("update_type", update_type_dict(), true),
        Field::new("exchange_ts", ts_utc_us(), true),
        Field::new("update_id", DataType::Int64, true),
        Field::new("sequence_number", DataType::Int64, true),
        Field::new("asks", ob_levels(), true),
        Field::new("bids", ob_levels(), true),
    ])
}
