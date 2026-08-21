//! Arrow helpers: dictionaries, nested levels, sort skip.

use anyhow::{anyhow, Result};
use arrow::array::{
    Array, ArrayRef, DictionaryArray, Float64Array, Int64Array, Int8Array, ListArray, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow::buffer::{OffsetBuffer, ScalarBuffer};
use arrow::compute::{lexsort_to_indices, take, SortColumn, SortOptions};
use arrow::datatypes::{DataType, Field, Int8Type, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use std::sync::Arc;

pub const SIDE_LABELS: &[&str] = &["buy", "sell"];
pub const UPDATE_TYPE_LABELS: &[&str] = &["snapshot", "delta"];

/// ClickHouse DateTime64(6,'UTC') target: Arrow timestamp(us, UTC).
pub fn ms_to_utc_us_array(ts_ms: &[i64]) -> TimestampMicrosecondArray {
    let us: Vec<i64> = ts_ms.iter().map(|v| v.saturating_mul(1000)).collect();
    TimestampMicrosecondArray::from(us).with_timezone("UTC")
}

/// In-place ms→µs conversion from an owned buffer (no extra alloc).
pub fn ms_to_utc_us_array_owned(mut ts_ms: Vec<i64>) -> TimestampMicrosecondArray {
    for v in &mut ts_ms {
        *v = v.saturating_mul(1000);
    }
    TimestampMicrosecondArray::from(ts_ms).with_timezone("UTC")
}

/// Repeat a single dictionary-encoded string `n` times (int32 indices).
pub fn constant_dictionary_array(
    value: &str,
    n: usize,
) -> DictionaryArray<arrow::datatypes::Int32Type> {
    let dictionary = StringArray::from(vec![value]);
    let indices = arrow::array::Int32Array::from(vec![0i32; n]);
    DictionaryArray::try_new(indices, Arc::new(dictionary)).expect("constant dict")
}

/// Repeat a trade symbol using the narrower index type required by the
/// canonical spot-trades schema.
pub fn constant_dictionary_array_i8(value: &str, n: usize) -> DictionaryArray<Int8Type> {
    let dictionary = StringArray::from(vec![value]);
    let indices = Int8Array::from(vec![0i8; n]);
    DictionaryArray::try_new(indices, Arc::new(dictionary)).expect("constant dict")
}

/// Build a dictionary array from integer codes + label table (int8 indices).
pub fn dictionary_from_codes(codes: &[i8], labels: &[&str]) -> DictionaryArray<Int8Type> {
    let dictionary = StringArray::from(labels.to_vec());
    let indices = Int8Array::from(codes.to_vec());
    DictionaryArray::try_new(indices, Arc::new(dictionary)).expect("codes dict")
}

/// Owned variant — takes codes without copying.
pub fn dictionary_from_codes_owned(codes: Vec<i8>, labels: &[&str]) -> DictionaryArray<Int8Type> {
    let dictionary = StringArray::from(labels.to_vec());
    let indices = Int8Array::from(codes);
    DictionaryArray::try_new(indices, Arc::new(dictionary)).expect("codes dict")
}

/// Build `list<struct<price:f64, volume:f64>>` from flat columns + int32 offsets.
pub fn list_struct_f64_from_flat(
    prices: &[f64],
    volumes: &[f64],
    offsets: &[i32],
) -> Result<ListArray> {
    list_struct_f64_from_flat_owned(prices.to_vec(), volumes.to_vec(), offsets.to_vec())
}

/// Owned variant — avoids intermediate `to_vec()` when caller can move buffers.
pub fn list_struct_f64_from_flat_owned(
    prices: Vec<f64>,
    volumes: Vec<f64>,
    offsets: Vec<i32>,
) -> Result<ListArray> {
    if prices.len() != volumes.len() {
        return Err(anyhow!(
            "price/volume length mismatch: {} vs {}",
            prices.len(),
            volumes.len()
        ));
    }
    if offsets.is_empty() {
        return Err(anyhow!("offsets must be non-empty"));
    }
    let price_arr = Float64Array::from(prices);
    let volume_arr = Float64Array::from(volumes);
    let struct_arr = StructArray::new(
        arrow::datatypes::Fields::from(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("volume", DataType::Float64, true),
        ]),
        vec![Arc::new(price_arr) as ArrayRef, Arc::new(volume_arr) as ArrayRef],
        None,
    );
    let field = Arc::new(Field::new(
        "item",
        DataType::Struct(arrow::datatypes::Fields::from(vec![
            Field::new("price", DataType::Float64, true),
            Field::new("volume", DataType::Float64, true),
        ])),
        true,
    ));
    let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
    Ok(ListArray::try_new(
        field,
        offsets,
        Arc::new(struct_arr),
        None,
    )?)
}

pub fn column_is_sorted_ascending(array: &dyn Array) -> bool {
    let n = array.len();
    if n <= 1 {
        return true;
    }
    if let Some(ts) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        for i in 1..n {
            if ts.value(i) < ts.value(i - 1) {
                return false;
            }
        }
        return true;
    }
    if let Some(vals) = array.as_any().downcast_ref::<Int64Array>() {
        for i in 1..n {
            if vals.value(i) < vals.value(i - 1) {
                return false;
            }
        }
        return true;
    }
    true
}

fn cast_batch_to_schema(batch: &RecordBatch, schema: &Schema) -> Result<RecordBatch> {
    if batch.schema().as_ref() == schema {
        return Ok(batch.clone());
    }
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let col = batch
            .column_by_name(field.name())
            .ok_or_else(|| anyhow!("missing column {}", field.name()))?
            .clone();
        columns.push(col);
    }
    Ok(RecordBatch::try_new(Arc::new(schema.clone()), columns)?)
}

/// Cast to schema and sort by keys if not already ordered.
pub fn prepare_table(
    batch: RecordBatch,
    schema: &Schema,
    sort_by: &[&str],
) -> Result<RecordBatch> {
    let out = cast_batch_to_schema(&batch, schema)?;
    if sort_by.is_empty() {
        return Ok(out);
    }
    let already = sort_by.iter().all(|key| {
        out.column_by_name(key)
            .map(|c| column_is_sorted_ascending(c.as_ref()))
            .unwrap_or(false)
    });
    if already {
        return Ok(out);
    }
    let options = SortOptions {
        descending: false,
        nulls_first: true,
    };
    let sort_columns: Result<Vec<_>> = sort_by
        .iter()
        .map(|key| {
            let values = out
                .column_by_name(key)
                .ok_or_else(|| anyhow!("sort key missing: {key}"))?
                .clone();
            Ok(SortColumn {
                values,
                options: Some(options),
            })
        })
        .collect();
    let indices = lexsort_to_indices(&sort_columns?, None)?;
    let columns: Result<Vec<ArrayRef>> = out
        .columns()
        .iter()
        .map(|c| Ok(take(c.as_ref(), &indices, None)?))
        .collect();
    Ok(RecordBatch::try_new(out.schema(), columns?)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trade_symbol_dictionary_matches_schema_index_type() {
        let symbols = constant_dictionary_array_i8("BTCUSDT", 2);
        let expected = crate::scheme::spot_trades_schema()
            .field_with_name("symbol")
            .expect("symbol field")
            .data_type()
            .clone();

        assert_eq!(symbols.data_type(), &expected);
    }
}

#[allow(dead_code)]
pub fn timestamp_type() -> DataType {
    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
}
