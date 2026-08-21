//! Fast spot-orderbook Parquet encode via TypedColumnWriter + precomputed list levels.
//!
//! Avoids ArrowWriter's nested `calculate_array_levels` path, which dominates OB write CPU.

use anyhow::{bail, Context, Result};
use arrow::array::{
    Array, DictionaryArray, Float64Array, Int64Array, ListArray, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{Int8Type, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::{add_encoded_arrow_schema_to_metadata, ArrowSchemaConverter};
use parquet::basic::{Compression, ZstdLevel};
use parquet::column::writer::{
    get_column_writer, get_typed_column_writer_mut, ColumnCloseResult,
};
use parquet::data_type::{ByteArray, DoubleType, Int64Type};
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{
    EnabledStatistics, WriterProperties, WriterPropertiesPtr, WriterVersion,
};
use parquet::file::writer::{SerializedFileWriter, SerializedPageWriter, TrackedWrite};
use parquet::schema::types::{ColumnDescPtr, ColumnPath};
use rayon::prelude::*;
use std::fs::{self, File};
use std::io::{Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::arrow_util::UPDATE_TYPE_LABELS;
use crate::scheme::{spot_orderbook_schema, ZSTD_LEVEL};

/// Flat columnar view of one OB row group (no Arrow ListArray required).
pub struct ObFlatCols<'a> {
    pub topic: &'a str,
    pub update_type_code: &'a [i8],
    /// Epoch milliseconds (converted to UTC µs on write).
    pub exchange_ts_ms: &'a [i64],
    pub update_id: &'a [i64],
    pub sequence_number: &'a [i64],
    pub ask_prices: &'a [f64],
    pub ask_volumes: &'a [f64],
    /// Row offsets, length = n_rows + 1, relative to `ask_prices` start (first entry 0).
    pub ask_offsets: &'a [i32],
    pub bid_prices: &'a [f64],
    pub bid_volumes: &'a [f64],
    pub bid_offsets: &'a [i32],
}

fn ob_writer_props(n_rows: usize, arrow_schema: &Schema) -> Result<WriterProperties> {
    let zstd = ZstdLevel::try_new(ZSTD_LEVEL).context("invalid zstd level")?;
    let mut props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_dictionary_enabled(false)
        .set_column_dictionary_enabled(ColumnPath::from("topic"), true)
        .set_column_dictionary_enabled(ColumnPath::from("update_type"), true)
        .set_statistics_enabled(EnabledStatistics::None)
        // Larger pages → fewer zstd frames / less encoder setup per RG leaf (~40MB).
        .set_data_page_size_limit(16 * 1024 * 1024)
        .set_max_row_group_row_count(Some(n_rows.max(1)))
        .build();
    add_encoded_arrow_schema_to_metadata(arrow_schema, &mut props);
    Ok(props)
}

/// Build def/rep levels for `list<item: struct<…>>` leaves with no nulls.
///
/// Empty list → one level slot at `empty_def` (asks present, no elements).
/// Non-empty → `len` slots at `max_def`, first rep=0 then rep=1.
fn build_list_levels(
    offsets: &[i32],
    n_rows: usize,
    max_def: i16,
    empty_def: i16,
) -> Result<(Vec<i16>, Vec<i16>)> {
    if offsets.len() != n_rows + 1 {
        bail!(
            "list offsets len {} != n_rows+1 {}",
            offsets.len(),
            n_rows + 1
        );
    }
    let n_values = offsets[n_rows] as usize;
    let mut n_empty = 0usize;
    for i in 0..n_rows {
        if offsets[i] == offsets[i + 1] {
            n_empty += 1;
        }
    }
    let n_levels = n_values + n_empty;

    let mut def = Vec::with_capacity(n_levels);
    let mut rep = Vec::with_capacity(n_levels);
    for i in 0..n_rows {
        let start = offsets[i] as usize;
        let end = offsets[i + 1] as usize;
        if start == end {
            def.push(empty_def);
            rep.push(0);
        } else {
            let len = end - start;
            def.resize(def.len() + len, max_def);
            rep.push(0);
            if len > 1 {
                rep.resize(rep.len() + (len - 1), 1);
            }
        }
    }
    Ok((def, rep))
}

/// Encode one DOUBLE list leaf into an in-memory column chunk (for parallel leaf encode).
fn encode_f64_leaf_chunk(
    descr: ColumnDescPtr,
    props: WriterPropertiesPtr,
    values: &[f64],
    def: &[i16],
    rep: &[i16],
) -> Result<(Bytes, ColumnCloseResult)> {
    let mut tracked = TrackedWrite::new(Vec::with_capacity(values.len().saturating_mul(3)));
    let close = {
        let page_writer = Box::new(SerializedPageWriter::new(&mut tracked));
        let mut col = get_column_writer(descr, props, page_writer);
        get_typed_column_writer_mut::<DoubleType>(&mut col).write_batch(
            values,
            Some(def),
            Some(rep),
        )?;
        col.close()?
    };
    let buf = tracked.into_inner()?;
    Ok((Bytes::from(buf), close))
}

fn write_optional_i64_col<W: Write + Send>(
    rg: &mut parquet::file::writer::SerializedRowGroupWriter<'_, W>,
    values: &[i64],
) -> Result<()> {
    let mut col = rg
        .next_column()?
        .ok_or_else(|| anyhow::anyhow!("expected i64 column"))?;
    let max_def = col.typed::<Int64Type>().get_descriptor().max_def_level();
    if max_def == 0 {
        col.typed::<Int64Type>().write_batch(values, None, None)?;
    } else {
        let defs = vec![max_def; values.len()];
        col.typed::<Int64Type>()
            .write_batch(values, Some(&defs), None)?;
    }
    col.close()?;
    Ok(())
}

fn write_const_byte_array_col<W: Write + Send>(
    rg: &mut parquet::file::writer::SerializedRowGroupWriter<'_, W>,
    value: &str,
    n: usize,
) -> Result<()> {
    let mut col = rg
        .next_column()?
        .ok_or_else(|| anyhow::anyhow!("expected byte_array column"))?;
    let max_def = col.typed::<parquet::data_type::ByteArrayType>()
        .get_descriptor()
        .max_def_level();
    let ba = ByteArray::from(value);
    // Chunk to keep peak alloc modest; clones are refcounted.
    const CHUNK: usize = 1 << 16;
    let mut i = 0usize;
    while i < n {
        let take = (n - i).min(CHUNK);
        let values = vec![ba.clone(); take];
        if max_def == 0 {
            col.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&values, None, None)?;
        } else {
            let defs = vec![max_def; take];
            col.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&values, Some(&defs), None)?;
        }
        i += take;
    }
    col.close()?;
    Ok(())
}

fn write_update_type_col<W: Write + Send>(
    rg: &mut parquet::file::writer::SerializedRowGroupWriter<'_, W>,
    codes: &[i8],
) -> Result<()> {
    let mut col = rg
        .next_column()?
        .ok_or_else(|| anyhow::anyhow!("expected update_type column"))?;
    let max_def = col.typed::<parquet::data_type::ByteArrayType>()
        .get_descriptor()
        .max_def_level();
    let labels: [ByteArray; 2] = [
        ByteArray::from(UPDATE_TYPE_LABELS[0]),
        ByteArray::from(UPDATE_TYPE_LABELS[1]),
    ];
    const CHUNK: usize = 1 << 16;
    let mut i = 0usize;
    while i < codes.len() {
        let take = (codes.len() - i).min(CHUNK);
        let mut values = Vec::with_capacity(take);
        for &c in &codes[i..i + take] {
            let idx = c as usize;
            if idx >= labels.len() {
                bail!("invalid update_type code {c}");
            }
            values.push(labels[idx].clone());
        }
        if max_def == 0 {
            col.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&values, None, None)?;
        } else {
            let defs = vec![max_def; take];
            col.typed::<parquet::data_type::ByteArrayType>()
                .write_batch(&values, Some(&defs), None)?;
        }
        i += take;
    }
    col.close()?;
    Ok(())
}

fn write_ob_row_group_into<W: Write + Send>(
    out: W,
    cols: &ObFlatCols<'_>,
    parallel_leaves: bool,
) -> Result<W> {
    let n = cols.update_type_code.len();
    if cols.exchange_ts_ms.len() != n
        || cols.update_id.len() != n
        || cols.sequence_number.len() != n
    {
        bail!("OB flat column length mismatch");
    }
    if cols.ask_offsets.len() != n + 1 || cols.bid_offsets.len() != n + 1 {
        bail!("OB offset length mismatch");
    }

    let arrow_schema = spot_orderbook_schema();
    let props = Arc::new(ob_writer_props(n, &arrow_schema)?);
    let parquet_schema = ArrowSchemaConverter::new()
        .convert(&arrow_schema)
        .context("arrow→parquet schema")?;

    // Leaf order: topic, update_type, ts, u, seq, ask.price, ask.vol, bid.price, bid.vol
    let ask_price_d = parquet_schema.column(5).clone();
    let ask_vol_d = parquet_schema.column(6).clone();
    let bid_price_d = parquet_schema.column(7).clone();
    let bid_vol_d = parquet_schema.column(8).clone();
    if ask_price_d.max_rep_level() != 1 {
        bail!("expected max_rep=1 for asks.price");
    }
    let max_def = ask_price_d.max_def_level();
    let empty_def = ask_price_d.repeated_ancestor_def_level() - 1;

    // Share def/rep across price+volume on each side.
    let (ask_def, ask_rep) =
        build_list_levels(cols.ask_offsets, n, max_def, empty_def)?;
    let (bid_def, bid_rep) =
        build_list_levels(cols.bid_offsets, n, max_def, empty_def)?;
    if cols.ask_prices.len() != cols.ask_offsets[n] as usize
        || cols.ask_volumes.len() != cols.ask_offsets[n] as usize
        || cols.bid_prices.len() != cols.bid_offsets[n] as usize
        || cols.bid_volumes.len() != cols.bid_offsets[n] as usize
    {
        bail!("list values/offsets length mismatch");
    }

    let ask_def = Arc::<[i16]>::from(ask_def);
    let ask_rep = Arc::<[i16]>::from(ask_rep);
    let bid_def = Arc::<[i16]>::from(bid_def);
    let bid_rep = Arc::<[i16]>::from(bid_rep);

    // Parallel zstd encode of the four heavy nested leaves.
    let leaf_jobs = [
        (ask_price_d, cols.ask_prices, Arc::clone(&ask_def), Arc::clone(&ask_rep)),
        (ask_vol_d, cols.ask_volumes, Arc::clone(&ask_def), Arc::clone(&ask_rep)),
        (bid_price_d, cols.bid_prices, Arc::clone(&bid_def), Arc::clone(&bid_rep)),
        (bid_vol_d, cols.bid_volumes, Arc::clone(&bid_def), Arc::clone(&bid_rep)),
    ];
    let leaf_chunks: Result<Vec<(Bytes, ColumnCloseResult)>> = if parallel_leaves {
        leaf_jobs
            .into_par_iter()
            .map(|(descr, values, def, rep)| {
                encode_f64_leaf_chunk(descr, Arc::clone(&props), values, &def, &rep)
            })
            .collect()
    } else {
        leaf_jobs
            .into_iter()
            .map(|(descr, values, def, rep)| {
                encode_f64_leaf_chunk(descr, Arc::clone(&props), values, &def, &rep)
            })
            .collect()
    };
    let leaf_chunks = leaf_chunks?;

    let mut writer =
        SerializedFileWriter::new(out, parquet_schema.root_schema_ptr(), Arc::clone(&props))?;

    {
        let mut rg = writer.next_row_group()?;
        write_const_byte_array_col(&mut rg, cols.topic, n)?;
        write_update_type_col(&mut rg, cols.update_type_code)?;

        let mut ts_us = Vec::with_capacity(n);
        ts_us.extend(cols.exchange_ts_ms.iter().map(|v| v.saturating_mul(1000)));
        write_optional_i64_col(&mut rg, &ts_us)?;
        write_optional_i64_col(&mut rg, cols.update_id)?;
        write_optional_i64_col(&mut rg, cols.sequence_number)?;

        for (bytes, close) in leaf_chunks {
            rg.append_column(&bytes, close)?;
        }
        rg.close()?;
    }

    writer.into_inner().map_err(Into::into)
}

/// Encode one OB row group into an in-memory Parquet file (single row group).
pub fn write_ob_row_group_bytes(cols: &ObFlatCols<'_>) -> Result<Vec<u8>> {
    write_ob_row_group_bytes_ex(cols, true)
}

/// Like [`write_ob_row_group_bytes`], with explicit control over leaf-level rayon.
/// Use `parallel_leaves=false` when the caller already runs many row groups / files
/// in parallel (avoids zstd oversubscription on small CPUs).
pub fn write_ob_row_group_bytes_ex(cols: &ObFlatCols<'_>, parallel_leaves: bool) -> Result<Vec<u8>> {
    let n = cols.update_type_code.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    // Rough capacity hint: nested f64 dominates.
    let levels = cols.ask_prices.len() + cols.bid_prices.len();
    let hint = 64 * 1024 + n * 32 + levels * 8;
    let buf = Vec::with_capacity(hint);
    let cursor = Cursor::new(buf);
    let cursor = write_ob_row_group_into(cursor, cols, parallel_leaves)?;
    Ok(cursor.into_inner())
}

/// Encode one OB row group to a path (single row group file).
pub fn write_ob_row_group_file(path: &Path, cols: &ObFlatCols<'_>) -> Result<usize> {
    let n = cols.update_type_code.len();
    if n == 0 {
        return Ok(0);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
    let _ = write_ob_row_group_into(file, cols, true)?;
    Ok(n)
}

/// Fast path for a spot-orderbook [`RecordBatch`] (extracts flat buffers then TypedColumnWriter).
pub fn write_ob_record_batch_bytes(batch: &RecordBatch) -> Result<Vec<u8>> {
    let owned = ob_flat_from_batch(batch)?;
    write_ob_row_group_bytes(&owned.as_cols())
}

struct OwnedObFlat {
    topic: String,
    update_type_code: Vec<i8>,
    exchange_ts_ms: Vec<i64>,
    update_id: Vec<i64>,
    sequence_number: Vec<i64>,
    ask_prices: Vec<f64>,
    ask_volumes: Vec<f64>,
    ask_offsets: Vec<i32>,
    bid_prices: Vec<f64>,
    bid_volumes: Vec<f64>,
    bid_offsets: Vec<i32>,
}

fn ob_flat_from_batch(batch: &RecordBatch) -> Result<OwnedObFlat> {
    let n = batch.num_rows();
    let topic = {
        let col = batch
            .column_by_name("topic")
            .ok_or_else(|| anyhow::anyhow!("missing topic"))?;
        let dict = col
            .as_any()
            .downcast_ref::<DictionaryArray<Int32Type>>()
            .ok_or_else(|| anyhow::anyhow!("topic not dictionary"))?;
        let values = dict
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| anyhow::anyhow!("topic dict values"))?;
        if dict.len() == 0 {
            String::new()
        } else {
            values.value(dict.key(0).unwrap_or(0) as usize).to_string()
        }
    };
    let update_type_code = {
        let col = batch
            .column_by_name("update_type")
            .ok_or_else(|| anyhow::anyhow!("missing update_type"))?;
        let dict = col
            .as_any()
            .downcast_ref::<DictionaryArray<Int8Type>>()
            .ok_or_else(|| anyhow::anyhow!("update_type not dictionary"))?;
        let mut codes = Vec::with_capacity(n);
        for i in 0..n {
            codes.push(dict.key(i).unwrap_or(0) as i8);
        }
        codes
    };
    let exchange_ts_ms = {
        let col = batch
            .column_by_name("exchange_ts")
            .ok_or_else(|| anyhow::anyhow!("missing exchange_ts"))?;
        let ts = col
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .ok_or_else(|| anyhow::anyhow!("exchange_ts not timestamp_us"))?;
        (0..n).map(|i| ts.value(i) / 1000).collect()
    };
    let update_id = batch
        .column_by_name("update_id")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .map(|a| a.values().to_vec())
        .ok_or_else(|| anyhow::anyhow!("update_id"))?;
    let sequence_number = batch
        .column_by_name("sequence_number")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .map(|a| a.values().to_vec())
        .ok_or_else(|| anyhow::anyhow!("sequence_number"))?;

    let (ask_prices, ask_volumes, ask_offsets) = extract_list_struct_f64(batch, "asks")?;
    let (bid_prices, bid_volumes, bid_offsets) = extract_list_struct_f64(batch, "bids")?;

    Ok(OwnedObFlat {
        topic,
        update_type_code,
        exchange_ts_ms,
        update_id,
        sequence_number,
        ask_prices,
        ask_volumes,
        ask_offsets,
        bid_prices,
        bid_volumes,
        bid_offsets,
    })
}

fn extract_list_struct_f64(
    batch: &RecordBatch,
    name: &str,
) -> Result<(Vec<f64>, Vec<f64>, Vec<i32>)> {
    let col = batch
        .column_by_name(name)
        .ok_or_else(|| anyhow::anyhow!("missing {name}"))?;
    let list = col
        .as_any()
        .downcast_ref::<ListArray>()
        .ok_or_else(|| anyhow::anyhow!("{name} not list"))?;
    let offsets: Vec<i32> = list.offsets().iter().copied().collect();
    let values = list.values();
    let struct_arr = values
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .ok_or_else(|| anyhow::anyhow!("{name} values not struct"))?;
    let prices = struct_arr
        .column_by_name("price")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .map(|a| a.values().to_vec())
        .ok_or_else(|| anyhow::anyhow!("{name}.price"))?;
    let volumes = struct_arr
        .column_by_name("volume")
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .map(|a| a.values().to_vec())
        .ok_or_else(|| anyhow::anyhow!("{name}.volume"))?;
    Ok((prices, volumes, offsets))
}

impl OwnedObFlat {
    fn as_cols(&self) -> ObFlatCols<'_> {
        ObFlatCols {
            topic: &self.topic,
            update_type_code: &self.update_type_code,
            exchange_ts_ms: &self.exchange_ts_ms,
            update_id: &self.update_id,
            sequence_number: &self.sequence_number,
            ask_prices: &self.ask_prices,
            ask_volumes: &self.ask_volumes,
            ask_offsets: &self.ask_offsets,
            bid_prices: &self.bid_prices,
            bid_volumes: &self.bid_volumes,
            bid_offsets: &self.bid_offsets,
        }
    }
}

/// Concatenate in-memory single-RG Parquet blobs (byte-level, no re-encode).
pub fn concat_parquet_bytes(shards: Vec<Vec<u8>>, dest: &Path) -> Result<usize> {
    if shards.is_empty() {
        bail!("concat_parquet_bytes: no inputs");
    }
    if shards.iter().all(|s| s.is_empty()) {
        return Ok(0);
    }
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = PathBuf::from(format!("{}.tmp", dest.display()));
    let output = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;

    let inputs: Vec<(Bytes, _)> = shards
        .into_iter()
        .filter(|s| !s.is_empty())
        .map(|s| {
            let bytes = Bytes::from(s);
            let metadata = ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&bytes)?;
            Ok::<_, anyhow::Error>((bytes, metadata))
        })
        .collect::<Result<Vec<_>>>()?;

    if inputs.is_empty() {
        let _ = fs::remove_file(&tmp);
        return Ok(0);
    }

    let expected = inputs[0].1.file_metadata().schema();
    for (_, metadata) in inputs.iter().skip(1) {
        if expected != metadata.file_metadata().schema() {
            bail!("concat inputs must share schema");
        }
    }

    let props = Arc::new(WriterProperties::builder().build());
    let schema = inputs[0].1.file_metadata().schema_descr().root_schema_ptr();
    let mut writer = SerializedFileWriter::new(output, schema, props)?;
    let mut total_rows = 0i64;

    for (input, metadata) in inputs {
        let column_indexes = metadata.column_index();
        let offset_indexes = metadata.offset_index();
        for (rg_idx, rg) in metadata.row_groups().iter().enumerate() {
            let rg_column_indexes = column_indexes.and_then(|ci| ci.get(rg_idx));
            let rg_offset_indexes = offset_indexes.and_then(|oi| oi.get(rg_idx));
            let mut rg_out = writer.next_row_group()?;
            for (col_idx, column) in rg.columns().iter().enumerate() {
                let column_index = rg_column_indexes.and_then(|row| row.get(col_idx)).cloned();
                let offset_index = rg_offset_indexes.and_then(|row| row.get(col_idx)).cloned();
                let result = parquet::column::writer::ColumnCloseResult {
                    bytes_written: column.compressed_size() as _,
                    rows_written: rg.num_rows() as _,
                    metadata: column.clone(),
                    bloom_filter: None,
                    column_index,
                    offset_index,
                };
                rg_out.append_column(&input, result)?;
            }
            rg_out.close()?;
            total_rows += rg.num_rows();
        }
    }
    writer.close()?;
    if dest.exists() {
        fs::remove_file(dest)?;
    }
    fs::rename(&tmp, dest)
        .with_context(|| format!("rename {} -> {}", tmp.display(), dest.display()))?;
    Ok(total_rows as usize)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow_util::{
        constant_dictionary_array, dictionary_from_codes_owned, list_struct_f64_from_flat_owned,
        ms_to_utc_us_array_owned,
    };
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    use std::sync::Arc;

    fn sample_batch() -> RecordBatch {
        let n = 3usize;
        let topic = "orderbook.50.BTCUSDT";
        let schema = Arc::new(spot_orderbook_schema());
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(constant_dictionary_array(topic, n)),
                Arc::new(dictionary_from_codes_owned(vec![0, 1, 1], UPDATE_TYPE_LABELS)),
                Arc::new(ms_to_utc_us_array_owned(vec![1_000, 2_000, 3_000])),
                Arc::new(Int64Array::from(vec![10, 11, 12])),
                Arc::new(Int64Array::from(vec![100, 101, 102])),
                Arc::new(
                    list_struct_f64_from_flat_owned(
                        vec![1.0, 2.0, 3.0, 4.0],
                        vec![0.1, 0.2, 0.3, 0.4],
                        vec![0, 2, 2, 4], // row1: 2 lvls, row2: empty, row3: 2 lvls
                    )
                    .unwrap(),
                ),
                Arc::new(
                    list_struct_f64_from_flat_owned(
                        vec![9.0],
                        vec![0.9],
                        vec![0, 1, 1, 1], // one bid on first row only
                    )
                    .unwrap(),
                ),
            ],
        )
        .unwrap()
    }

    #[test]
    fn fast_write_roundtrip_matches_rows() {
        let batch = sample_batch();
        let owned = ob_flat_from_batch(&batch).unwrap();
        let bytes = write_ob_row_group_bytes(&owned.as_cols()).unwrap();
        assert!(!bytes.is_empty());
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
                .unwrap()
                .build()
                .unwrap();
        let mut total = 0usize;
        for b in reader {
            let b = b.unwrap();
            total += b.num_rows();
            assert!(b.column_by_name("asks").is_some());
            assert!(b.column_by_name("bids").is_some());
        }
        assert_eq!(total, 3);
    }

    #[test]
    fn schema_leaf_levels() {
        let arrow_schema = spot_orderbook_schema();
        let pq = ArrowSchemaConverter::new().convert(&arrow_schema).unwrap();
        // leaves: topic, update_type, ts, u, seq, ask.price, ask.vol, bid.price, bid.vol
        assert_eq!(pq.num_columns(), 9);
        let ask_price = pq.column(5);
        assert_eq!(ask_price.max_rep_level(), 1);
        assert_eq!(ask_price.max_def_level(), 4);
        assert_eq!(ask_price.repeated_ancestor_def_level(), 2);
    }
}
