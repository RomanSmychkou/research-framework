//! Extract historical spot order-book ZIP JSONL into Hive-style Parquet.

use anyhow::{anyhow, bail, Context, Result};
use arrow::array::Int64Array;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use hive_parquet::{
    coalesce_requested_files, concat_parquet_bytes, constant_dictionary_array,
    dictionary_from_codes_owned, finalize_parquet_shards, hive_partition_dir,
    inflate_zip_member_libdeflate, list_struct_f64_from_flat_owned, load_dotenv,
    ms_to_utc_us_array_owned, print_run_config, remove_source_outputs, requested_file_parquet_path,
    source_already_extracted, spot_orderbook_schema, unique_staging_path, utc_day_range_ms,
    write_ob_row_group_bytes_ex, TimeWindow, TsFilter, YyyymmCursorU32, ObFlatCols, ParquetSink,
    RequestedFile, UPDATE_TYPE_LABELS, PARQUET_ROOT, SPOT_ORDERBOOK_ROWS_PER_GROUP,
    SPOT_ORDERBOOK_SORT_BY, ZSTD_LEVEL,
};
use indicatif::{ProgressBar, ProgressStyle};
use memchr::memchr;
use rayon::prelude::*;
use simd_json::prelude::*;
use simd_json::BorrowedValue;
use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};
use zip::ZipArchive;

const JSONL_READ_CHUNK: usize = 8 << 20;
static REQUESTED_OUTPUTS: OnceLock<RwLock<HashMap<String, PathBuf>>> = OnceLock::new();
static REQUESTED_FINALS: OnceLock<RwLock<HashMap<String, PathBuf>>> = OnceLock::new();

fn requested_output(stem: &str) -> Option<PathBuf> {
    REQUESTED_OUTPUTS
        .get()
        .and_then(|m| m.read().ok()?.get(stem).cloned())
}

fn requested_final(stem: &str) -> Option<PathBuf> {
    REQUESTED_FINALS
        .get()
        .and_then(|m| m.read().ok()?.get(stem).cloned())
}

fn register_requested_outputs(jobs: &[(RequestedFile, TimeWindow)]) -> Result<()> {
    let outputs = REQUESTED_OUTPUTS.get_or_init(|| RwLock::new(HashMap::new()));
    let finals = REQUESTED_FINALS.get_or_init(|| RwLock::new(HashMap::new()));
    let mut outputs = outputs
        .write()
        .map_err(|_| anyhow!("output registry poisoned"))?;
    let mut finals = finals
        .write()
        .map_err(|_| anyhow!("final dest registry poisoned"))?;
    outputs.clear();
    finals.clear();
    for (file, _) in jobs {
        let stem = source_stem(&file.path);
        let dest = requested_file_parquet_path(file, "ob")?;
        let shard = unique_staging_path(&format!("ob-{stem}"));
        outputs.insert(stem.clone(), shard);
        finals.insert(stem, dest);
    }
    Ok(())
}

fn publish_chunk_parquets() -> Result<()> {
    let outputs = REQUESTED_OUTPUTS
        .get()
        .ok_or_else(|| anyhow!("output registry missing"))?;
    let finals = REQUESTED_FINALS
        .get()
        .ok_or_else(|| anyhow!("final dest registry missing"))?;
    let outputs = outputs
        .read()
        .map_err(|_| anyhow!("output registry poisoned"))?;
    let finals = finals
        .read()
        .map_err(|_| anyhow!("final dest registry poisoned"))?;
    let mut by_dest: HashMap<PathBuf, Vec<PathBuf>> = HashMap::new();
    for (stem, shard) in outputs.iter() {
        let Some(dest) = finals.get(stem) else {
            continue;
        };
        by_dest.entry(dest.clone()).or_default().push(shard.clone());
    }
    drop(outputs);
    drop(finals);
    for (dest, mut shards) in by_dest {
        shards.sort();
        finalize_parquet_shards(&shards, &dest)?;
    }
    Ok(())
}
/// Keep fully-decoded JSONL in RAM up to this size for within-file parallel / libdeflate path.
const MAX_IN_MEMORY_JSONL: u64 = 2 << 30; // 2 GiB
/// Rough average levels per side for reserve heuristics.
const AVG_LEVELS_PER_ROW: usize = 32;

/// Result of a batch extract over [`RequestedFile`] jobs.
#[derive(Clone, Debug, Default)]
pub struct ExtractStats {
    pub rows: usize,
    pub files: usize,
    pub workers_used: usize,
}

/// Partition key: interned topic + YYYYMM as u32 (e.g. 202505).
#[derive(Clone, PartialEq, Eq, Hash)]
struct PartKey {
    topic: Arc<str>,
    yyyymm: u32,
}

struct ObPartitionBuffer {
    topic: Arc<str>,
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
    n: usize,
}

impl ObPartitionBuffer {
    fn new(topic: Arc<str>) -> Self {
        Self {
            topic,
            update_type_code: Vec::new(),
            exchange_ts_ms: Vec::new(),
            update_id: Vec::new(),
            sequence_number: Vec::new(),
            ask_prices: Vec::new(),
            ask_volumes: Vec::new(),
            ask_offsets: vec![0],
            bid_prices: Vec::new(),
            bid_volumes: Vec::new(),
            bid_offsets: vec![0],
            n: 0,
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.n
    }

    fn reserve_rows(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        self.update_type_code.reserve(n);
        self.exchange_ts_ms.reserve(n);
        self.update_id.reserve(n);
        self.sequence_number.reserve(n);
        self.ask_offsets.reserve(n);
        self.bid_offsets.reserve(n);
        let levels = n.saturating_mul(AVG_LEVELS_PER_ROW);
        self.ask_prices.reserve(levels);
        self.ask_volumes.reserve(levels);
        self.bid_prices.reserve(levels);
        self.bid_volumes.reserve(levels);
    }

    fn reserve_exact(&mut self, rows: usize, ask_levels: usize, bid_levels: usize) {
        self.update_type_code.reserve(rows);
        self.exchange_ts_ms.reserve(rows);
        self.update_id.reserve(rows);
        self.sequence_number.reserve(rows);
        self.ask_offsets.reserve(rows);
        self.bid_offsets.reserve(rows);
        self.ask_prices.reserve(ask_levels);
        self.ask_volumes.reserve(ask_levels);
        self.bid_prices.reserve(bid_levels);
        self.bid_volumes.reserve(bid_levels);
    }

    /// Append another buffer's rows (ordered merge of within-file chunks).
    fn append_buffer(&mut self, other: ObPartitionBuffer) {
        if other.n == 0 {
            return;
        }
        self.update_type_code
            .extend_from_slice(&other.update_type_code);
        self.exchange_ts_ms
            .extend_from_slice(&other.exchange_ts_ms);
        self.update_id.extend_from_slice(&other.update_id);
        self.sequence_number
            .extend_from_slice(&other.sequence_number);
        let ask_base = self.ask_prices.len() as i32;
        self.ask_prices.extend_from_slice(&other.ask_prices);
        self.ask_volumes.extend_from_slice(&other.ask_volumes);
        for &off in other.ask_offsets.iter().skip(1) {
            self.ask_offsets.push(ask_base + off);
        }
        let bid_base = self.bid_prices.len() as i32;
        self.bid_prices.extend_from_slice(&other.bid_prices);
        self.bid_volumes.extend_from_slice(&other.bid_volumes);
        for &off in other.bid_offsets.iter().skip(1) {
            self.bid_offsets.push(bid_base + off);
        }
        self.n += other.n;
    }

    fn append_row(
        &mut self,
        ts_ms: i64,
        type_code: i8,
        update_id: i64,
        seq: i64,
        asks: &[(f64, f64)],
        bids: &[(f64, f64)],
    ) {
        self.update_type_code.push(type_code);
        self.exchange_ts_ms.push(ts_ms);
        self.update_id.push(update_id);
        self.sequence_number.push(seq);
        for &(p, v) in asks {
            self.ask_prices.push(p);
            self.ask_volumes.push(v);
        }
        self.ask_offsets.push(self.ask_prices.len() as i32);
        for &(p, v) in bids {
            self.bid_prices.push(p);
            self.bid_volumes.push(v);
        }
        self.bid_offsets.push(self.bid_prices.len() as i32);
        self.n += 1;
    }

    fn append_levels_from_value(
        prices: &mut Vec<f64>,
        volumes: &mut Vec<f64>,
        raw: Option<&BorrowedValue<'_>>,
        name: &str,
    ) -> Result<()> {
        let Some(raw) = raw else {
            return Ok(());
        };
        let list = raw
            .as_array()
            .ok_or_else(|| anyhow!("Order-book field {name:?} must be a list"))?;
        for level in list.iter() {
            let pair = level
                .as_array()
                .ok_or_else(|| anyhow!("level in {name} must be [price, volume]"))?;
            if pair.len() < 2 {
                bail!("level in {name} must be [price, volume]");
            }
            prices.push(json_f64(&pair[0])?);
            volumes.push(json_f64(&pair[1])?);
        }
        Ok(())
    }

    fn append_from_borrowed(
        &mut self,
        ts_ms: i64,
        type_code: i8,
        data: &BorrowedValue<'_>,
    ) -> Result<()> {
        let obj = data
            .as_object()
            .ok_or_else(|| anyhow!("Order-book record has no valid data object"))?;
        let update_id = json_i64(obj.get("u").ok_or_else(|| anyhow!("missing data.u"))?)?;
        let seq = json_i64(obj.get("seq").ok_or_else(|| anyhow!("missing data.seq"))?)?;
        self.update_type_code.push(type_code);
        self.exchange_ts_ms.push(ts_ms);
        self.update_id.push(update_id);
        self.sequence_number.push(seq);
        Self::append_levels_from_value(
            &mut self.ask_prices,
            &mut self.ask_volumes,
            obj.get("a"),
            "a",
        )?;
        self.ask_offsets.push(self.ask_prices.len() as i32);
        Self::append_levels_from_value(
            &mut self.bid_prices,
            &mut self.bid_volumes,
            obj.get("b"),
            "b",
        )?;
        self.bid_offsets.push(self.bid_prices.len() as i32);
        self.n += 1;
        Ok(())
    }

    /// Move buffers into an Arrow batch (zero-copy from Vecs).
    fn into_batch(mut self) -> Result<RecordBatch> {
        let n = self.n;
        if n == 0 {
            bail!("into_batch on empty buffer");
        }
        let schema = spot_orderbook_schema();
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(constant_dictionary_array(&self.topic, n)),
                Arc::new(dictionary_from_codes_owned(
                    std::mem::take(&mut self.update_type_code),
                    UPDATE_TYPE_LABELS,
                )),
                Arc::new(ms_to_utc_us_array_owned(std::mem::take(
                    &mut self.exchange_ts_ms,
                ))),
                Arc::new(Int64Array::from(std::mem::take(&mut self.update_id))),
                Arc::new(Int64Array::from(std::mem::take(&mut self.sequence_number))),
                Arc::new(list_struct_f64_from_flat_owned(
                    std::mem::take(&mut self.ask_prices),
                    std::mem::take(&mut self.ask_volumes),
                    std::mem::take(&mut self.ask_offsets),
                )?),
                Arc::new(list_struct_f64_from_flat_owned(
                    std::mem::take(&mut self.bid_prices),
                    std::mem::take(&mut self.bid_volumes),
                    std::mem::take(&mut self.bid_offsets),
                )?),
            ],
        )
        .map_err(Into::into)
    }

    fn take_batch(&mut self) -> Result<RecordBatch> {
        let topic = Arc::clone(&self.topic);
        let taken = ObPartitionBuffer {
            topic: Arc::clone(&topic),
            update_type_code: std::mem::take(&mut self.update_type_code),
            exchange_ts_ms: std::mem::take(&mut self.exchange_ts_ms),
            update_id: std::mem::take(&mut self.update_id),
            sequence_number: std::mem::take(&mut self.sequence_number),
            ask_prices: std::mem::take(&mut self.ask_prices),
            ask_volumes: std::mem::take(&mut self.ask_volumes),
            ask_offsets: std::mem::take(&mut self.ask_offsets),
            bid_prices: std::mem::take(&mut self.bid_prices),
            bid_volumes: std::mem::take(&mut self.bid_volumes),
            bid_offsets: std::mem::take(&mut self.bid_offsets),
            n: self.n,
        };
        self.ask_offsets.push(0);
        self.bid_offsets.push(0);
        self.n = 0;
        taken.into_batch()
    }
}

fn json_f64(v: &BorrowedValue<'_>) -> Result<f64> {
    match v {
        BorrowedValue::Static(simd_json::StaticNode::F64(f)) => Ok(*f),
        BorrowedValue::Static(simd_json::StaticNode::I64(i)) => Ok(*i as f64),
        BorrowedValue::Static(simd_json::StaticNode::U64(u)) => Ok(*u as f64),
        BorrowedValue::String(s) => s.parse().context("parse f64 string"),
        other => bail!("cannot parse f64 from {other:?}"),
    }
}

fn json_i64(v: &BorrowedValue<'_>) -> Result<i64> {
    match v {
        BorrowedValue::Static(simd_json::StaticNode::I64(i)) => Ok(*i),
        BorrowedValue::Static(simd_json::StaticNode::U64(u)) => Ok(*u as i64),
        BorrowedValue::Static(simd_json::StaticNode::F64(f)) => Ok(*f as i64),
        BorrowedValue::String(s) => s.parse().context("parse i64 string"),
        other => bail!("cannot parse i64 from {other:?}"),
    }
}

#[inline]
fn type_code_from_bytes(s: &[u8]) -> Option<i8> {
    match s {
        b"snapshot" => Some(0),
        b"delta" => Some(1),
        _ => None,
    }
}

fn type_code_from_str(s: &str) -> Result<i8> {
    match s {
        "snapshot" => Ok(0),
        "delta" => Ok(1),
        other => bail!("Unknown order-book record type: {other:?}"),
    }
}

/// Parse `YYYY-MM-DD_SYMBOL_obN.data.zip` without regex.
fn parse_orderbook_filename(filename: &str) -> Result<(i32, i32, i32, String, i32)> {
    let stem = filename
        .strip_suffix(".data.zip")
        .ok_or_else(|| anyhow!("Unexpected order-book filename: {filename:?}"))?;
    let (date, rest) = stem
        .split_once('_')
        .ok_or_else(|| anyhow!("Unexpected order-book filename: {filename:?}"))?;
    let (symbol, levels_part) = rest
        .rsplit_once("_ob")
        .ok_or_else(|| anyhow!("Unexpected order-book filename: {filename:?}"))?;
    let mut d = date.split('-');
    let year: i32 = d
        .next()
        .ok_or_else(|| anyhow!("bad date"))?
        .parse()
        .context("year")?;
    let month: i32 = d
        .next()
        .ok_or_else(|| anyhow!("bad date"))?
        .parse()
        .context("month")?;
    let day: i32 = d
        .next()
        .ok_or_else(|| anyhow!("bad date"))?
        .parse()
        .context("day")?;
    if d.next().is_some() || year < 1000 || !(1..=12).contains(&month) || !(1..=31).contains(&day)
    {
        bail!("Unexpected order-book filename: {filename:?}");
    }
    if symbol.is_empty() || !symbol.chars().all(|c| c.is_ascii_alphanumeric()) {
        bail!("Unexpected order-book filename: {filename:?}");
    }
    let levels: i32 = levels_part.parse().context("levels")?;
    Ok((year, month, day, symbol.to_string(), levels))
}

fn source_stem(path: &Path) -> String {
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if let Some(stem) = name.strip_suffix(".data.zip") {
        stem.to_string()
    } else {
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_string()
    }
}

fn resolve_lake_root() -> PathBuf {
    let sample = hive_partition_dir(
        PARQUET_ROOT,
        &[("topic", "_"), ("YYYYMM", "000000")],
    );
    sample
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.to_path_buf())
        .unwrap_or(sample)
}

fn expected_ob_paths(_path: &Path, stem: &str) -> Vec<PathBuf> {
    requested_final(stem).into_iter().collect()
}

fn dest_for_partition(topic: &str, yyyymm: u32, source_stem: &str) -> PathBuf {
    let _ = (topic, yyyymm);
    requested_output(source_stem).expect("requested output registered before extraction")
}

fn file_meta(path: &Path) -> Result<(Arc<str>, u32, String)> {
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow!("bad filename"))?;
    let (year, month, _day, symbol, levels) = parse_orderbook_filename(name)?;
    let topic: Arc<str> = Arc::from(format!("orderbook.{levels}.{symbol}"));
    let yyyymm = (year as u32) * 100 + (month as u32);
    Ok((topic, yyyymm, source_stem(path)))
}

pub fn raw_orderbook_dir() -> PathBuf {
    hive_parquet::resolve_project_path("data_storage/raw_history/spot_ob")
}

#[inline]
fn estimate_rows_from_bytes(nbytes: usize) -> usize {
    // Conservative lower bound: typical OB JSONL lines are hundreds of bytes+.
    (nbytes / 512).max(64)
}

// ── ultra-fast JSONL scanner (hot path) ─────────────────────────────────────

#[inline]
fn skip_ws(buf: &[u8], i: &mut usize) {
    while *i < buf.len() && matches!(buf[*i], b' ' | b'\t' | b'\n' | b'\r') {
        *i += 1;
    }
}

#[inline]
fn expect_byte(buf: &[u8], i: &mut usize, b: u8) -> Result<(), ()> {
    skip_ws(buf, i);
    if *i >= buf.len() || buf[*i] != b {
        return Err(());
    }
    *i += 1;
    Ok(())
}

/// Unescaped JSON string body (no escapes in our OB feeds for keys/topics/prices).
#[inline]
fn parse_json_string<'a>(buf: &'a [u8], i: &mut usize) -> Result<&'a [u8], ()> {
    skip_ws(buf, i);
    if *i >= buf.len() || buf[*i] != b'"' {
        return Err(());
    }
    *i += 1;
    let start = *i;
    while *i < buf.len() {
        let c = buf[*i];
        if c == b'"' {
            let out = &buf[start..*i];
            *i += 1;
            return Ok(out);
        }
        if c == b'\\' {
            return Err(());
        }
        *i += 1;
    }
    Err(())
}

#[inline]
fn parse_i64_bytes(s: &[u8]) -> Option<i64> {
    lexical_core::parse::<i64>(s).ok()
}

#[inline]
fn parse_f64_bytes(s: &[u8]) -> Option<f64> {
    lexical_core::parse::<f64>(s).ok()
}

/// Fast path for quoted decimals like `"111723.00"` / `"0.00123"` (no exponent).
#[inline]
fn parse_quoted_decimal(s: &[u8]) -> Option<f64> {
    if s.is_empty() {
        return None;
    }
    let (neg, digits) = match s[0] {
        b'-' => (true, &s[1..]),
        b'+' => (false, &s[1..]),
        _ => (false, s),
    };
    if digits.is_empty() {
        return None;
    }
    let mut int_part: u64 = 0;
    let mut i = 0usize;
    let mut saw_digit = false;
    while i < digits.len() && digits[i].is_ascii_digit() {
        int_part = int_part
            .checked_mul(10)?
            .checked_add((digits[i] - b'0') as u64)?;
        i += 1;
        saw_digit = true;
    }
    let mut frac = 0.0;
    if i < digits.len() && digits[i] == b'.' {
        i += 1;
        let mut scale = 0.1;
        while i < digits.len() && digits[i].is_ascii_digit() {
            frac += (digits[i] - b'0') as f64 * scale;
            scale *= 0.1;
            i += 1;
            saw_digit = true;
        }
    }
    if !saw_digit || i != digits.len() {
        return None; // exponent / junk → lexical fallback
    }
    let v = int_part as f64 + frac;
    Some(if neg { -v } else { v })
}

#[inline]
fn parse_f64_string_body(s: &[u8]) -> Option<f64> {
    if let Some(v) = parse_quoted_decimal(s) {
        return Some(v);
    }
    parse_f64_bytes(s)
}

fn parse_i64_value(buf: &[u8], i: &mut usize) -> Result<i64, ()> {
    skip_ws(buf, i);
    if *i < buf.len() && buf[*i] == b'"' {
        return parse_i64_bytes(parse_json_string(buf, i)?).ok_or(());
    }
    let start = *i;
    if *i < buf.len() && (buf[*i] == b'-' || buf[*i] == b'+') {
        *i += 1;
    }
    while *i < buf.len() && buf[*i].is_ascii_digit() {
        *i += 1;
    }
    if *i < buf.len() && buf[*i] == b'.' {
        while *i < buf.len()
            && (buf[*i].is_ascii_digit()
                || buf[*i] == b'.'
                || buf[*i] == b'e'
                || buf[*i] == b'E'
                || buf[*i] == b'-'
                || buf[*i] == b'+')
        {
            *i += 1;
        }
        return Ok(parse_f64_bytes(&buf[start..*i]).ok_or(())? as i64);
    }
    parse_i64_bytes(&buf[start..*i]).ok_or(())
}

fn parse_f64_value(buf: &[u8], i: &mut usize) -> Result<f64, ()> {
    skip_ws(buf, i);
    if *i < buf.len() && buf[*i] == b'"' {
        return parse_f64_string_body(parse_json_string(buf, i)?).ok_or(());
    }
    let start = *i;
    if *i < buf.len() && (buf[*i] == b'-' || buf[*i] == b'+') {
        *i += 1;
    }
    while *i < buf.len()
        && (buf[*i].is_ascii_digit()
            || buf[*i] == b'.'
            || buf[*i] == b'e'
            || buf[*i] == b'E'
            || buf[*i] == b'-'
            || buf[*i] == b'+')
    {
        *i += 1;
    }
    if start == *i {
        return Err(());
    }
    parse_f64_bytes(&buf[start..*i]).ok_or(())
}

/// Parse `[[p,v],...]` pushing into flat price/volume vecs. Supports numeric strings.
fn parse_level_array(
    buf: &[u8],
    i: &mut usize,
    prices: &mut Vec<f64>,
    volumes: &mut Vec<f64>,
) -> Result<(), ()> {
    expect_byte(buf, i, b'[')?;
    loop {
        skip_ws(buf, i);
        if *i >= buf.len() {
            return Err(());
        }
        if buf[*i] == b']' {
            *i += 1;
            return Ok(());
        }
        if buf[*i] == b',' {
            *i += 1;
            continue;
        }
        expect_byte(buf, i, b'[')?;
        let p = parse_f64_value(buf, i)?;
        expect_byte(buf, i, b',')?;
        let v = parse_f64_value(buf, i)?;
        expect_byte(buf, i, b']')?;
        prices.push(p);
        volumes.push(v);
    }
}

fn skip_json_value(buf: &[u8], i: &mut usize) -> Result<(), ()> {
    skip_ws(buf, i);
    if *i >= buf.len() {
        return Err(());
    }
    match buf[*i] {
        b'"' => {
            parse_json_string(buf, i)?;
            Ok(())
        }
        b'{' => {
            *i += 1;
            loop {
                skip_ws(buf, i);
                if *i < buf.len() && buf[*i] == b'}' {
                    *i += 1;
                    return Ok(());
                }
                if *i < buf.len() && buf[*i] == b',' {
                    *i += 1;
                    continue;
                }
                parse_json_string(buf, i)?;
                expect_byte(buf, i, b':')?;
                skip_json_value(buf, i)?;
            }
        }
        b'[' => {
            *i += 1;
            loop {
                skip_ws(buf, i);
                if *i < buf.len() && buf[*i] == b']' {
                    *i += 1;
                    return Ok(());
                }
                if *i < buf.len() && buf[*i] == b',' {
                    *i += 1;
                    continue;
                }
                skip_json_value(buf, i)?;
            }
        }
        b't' => {
            *i += 4;
            Ok(())
        }
        b'f' => {
            *i += 5;
            Ok(())
        }
        b'n' => {
            *i += 4;
            Ok(())
        }
        b'-' | b'0'..=b'9' => {
            parse_f64_value(buf, i)?;
            Ok(())
        }
        _ => Err(()),
    }
}

/// Skip remaining key/values until the closing `}` of the current object (already inside).
fn skip_rest_of_object(buf: &[u8], i: &mut usize) -> Result<(), ()> {
    loop {
        skip_ws(buf, i);
        if *i >= buf.len() {
            return Err(());
        }
        if buf[*i] == b'}' {
            *i += 1;
            return Ok(());
        }
        if buf[*i] == b',' {
            *i += 1;
            continue;
        }
        let _key = parse_json_string(buf, i)?;
        expect_byte(buf, i, b':')?;
        skip_json_value(buf, i)?;
    }
}

/// Parse one OB JSONL object into `buf`.
///
/// `Ok(true)` keep scanning; `Ok(false)` stop file (`ts >= end`, sorted ascending);
/// `Err(())` malformed (caller may fall back to simd-json/serde).
///
/// When `ts` precedes `data` (Bybit), out-of-window rows skip level parsing.
fn try_parse_ob_line_into_buf(
    line: &[u8],
    buf: &mut ObPartitionBuffer,
    window: TimeWindow,
) -> Result<bool, ()> {
    let ask_rb = buf.ask_prices.len();
    let bid_rb = buf.bid_prices.len();
    let filter = !window.is_unbounded();
    let res = (|| -> Result<bool, ()> {
        let mut i = 0usize;
        expect_byte(line, &mut i, b'{')?;

        let mut record_type: Option<&[u8]> = None;
        let mut ts_ms: Option<i64> = None;
        let mut update_id: Option<i64> = None;
        let mut seq: Option<i64> = None;

        loop {
            skip_ws(line, &mut i);
            if i < line.len() && line[i] == b'}' {
                break;
            }
            if i < line.len() && line[i] == b',' {
                i += 1;
                continue;
            }
            let key = parse_json_string(line, &mut i)?;
            expect_byte(line, &mut i, b':')?;
            match key {
                b"type" => record_type = Some(parse_json_string(line, &mut i)?),
                b"ts" => {
                    let t = parse_i64_value(line, &mut i)?;
                    if filter {
                        match window.classify_ts(t) {
                            TsFilter::Keep => ts_ms = Some(t),
                            TsFilter::SkipBeforeStart => {
                                skip_rest_of_object(line, &mut i)?;
                                return Ok(true);
                            }
                            TsFilter::PastEnd => {
                                skip_rest_of_object(line, &mut i)?;
                                return Ok(false);
                            }
                        }
                    } else {
                        ts_ms = Some(t);
                    }
                }
                b"topic" => {
                    let _ = parse_json_string(line, &mut i)?;
                }
                b"data" => {
                    expect_byte(line, &mut i, b'{')?;
                    loop {
                        skip_ws(line, &mut i);
                        if i < line.len() && line[i] == b'}' {
                            i += 1;
                            break;
                        }
                        if i < line.len() && line[i] == b',' {
                            i += 1;
                            continue;
                        }
                        let dk = parse_json_string(line, &mut i)?;
                        expect_byte(line, &mut i, b':')?;
                        match dk {
                            b"u" => update_id = Some(parse_i64_value(line, &mut i)?),
                            b"seq" => seq = Some(parse_i64_value(line, &mut i)?),
                            b"a" => {
                                parse_level_array(
                                    line,
                                    &mut i,
                                    &mut buf.ask_prices,
                                    &mut buf.ask_volumes,
                                )?;
                            }
                            b"b" => {
                                parse_level_array(
                                    line,
                                    &mut i,
                                    &mut buf.bid_prices,
                                    &mut buf.bid_volumes,
                                )?;
                            }
                            _ => skip_json_value(line, &mut i)?,
                        }
                    }
                }
                _ => skip_json_value(line, &mut i)?,
            }
        }

        let type_code = type_code_from_bytes(record_type.ok_or(())?).ok_or(())?;
        let ts_ms = ts_ms.ok_or(())?;
        if filter {
            match window.classify_ts(ts_ms) {
                TsFilter::Keep => {}
                TsFilter::SkipBeforeStart => {
                    buf.ask_prices.truncate(ask_rb);
                    buf.ask_volumes.truncate(ask_rb);
                    buf.bid_prices.truncate(bid_rb);
                    buf.bid_volumes.truncate(bid_rb);
                    return Ok(true);
                }
                TsFilter::PastEnd => {
                    buf.ask_prices.truncate(ask_rb);
                    buf.ask_volumes.truncate(ask_rb);
                    buf.bid_prices.truncate(bid_rb);
                    buf.bid_volumes.truncate(bid_rb);
                    return Ok(false);
                }
            }
        }
        let update_id = update_id.ok_or(())?;
        let seq = seq.ok_or(())?;

        buf.update_type_code.push(type_code);
        buf.exchange_ts_ms.push(ts_ms);
        buf.update_id.push(update_id);
        buf.sequence_number.push(seq);
        buf.ask_offsets.push(buf.ask_prices.len() as i32);
        buf.bid_offsets.push(buf.bid_prices.len() as i32);
        buf.n += 1;
        Ok(true)
    })();

    if res.is_err() {
        buf.ask_prices.truncate(ask_rb);
        buf.ask_volumes.truncate(ask_rb);
        buf.bid_prices.truncate(bid_rb);
        buf.bid_volumes.truncate(bid_rb);
    }
    res
}

fn ingest_line_known_topic(
    line: &[u8],
    buf: &mut ObPartitionBuffer,
    scratch: &mut Vec<u8>,
    window: TimeWindow,
) -> Result<bool> {
    match try_parse_ob_line_into_buf(line, buf, window) {
        Ok(cont) => return Ok(cont),
        Err(()) => {}
    }
    scratch.clear();
    scratch.extend_from_slice(line);
    match simd_json::to_borrowed_value(scratch) {
        Ok(v) => ingest_borrowed_into_buf(&v, buf, window),
        Err(_) => ingest_serde_into_buf(line, buf, window),
    }
}

fn ingest_borrowed_into_buf(
    v: &BorrowedValue<'_>,
    buf: &mut ObPartitionBuffer,
    window: TimeWindow,
) -> Result<bool> {
    let obj = v
        .as_object()
        .ok_or_else(|| anyhow!("Expected each JSONL line to contain a JSON object"))?;
    let ts_ms = json_i64(
        obj.get("ts")
            .ok_or_else(|| anyhow!("Order-book record has invalid ts"))?,
    )?;
    if !window.is_unbounded() {
        match window.classify_ts(ts_ms) {
            TsFilter::Keep => {}
            TsFilter::SkipBeforeStart => return Ok(true),
            TsFilter::PastEnd => return Ok(false),
        }
    }
    let data = obj
        .get("data")
        .ok_or_else(|| anyhow!("Order-book record has no valid data object"))?;
    let record_type = obj
        .get("type")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow!("Unknown order-book record type"))?;
    let type_code = type_code_from_str(record_type)?;
    buf.append_from_borrowed(ts_ms, type_code, data)?;
    Ok(true)
}

fn ingest_serde_into_buf(
    line: &[u8],
    buf: &mut ObPartitionBuffer,
    window: TimeWindow,
) -> Result<bool> {
    let record: serde_json::Value = serde_json::from_slice(line).context("json parse")?;
    let obj = record
        .as_object()
        .ok_or_else(|| anyhow!("Expected each JSONL line to contain a JSON object"))?;
    let ts_ms = obj
        .get("ts")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| anyhow!("Order-book record has invalid ts"))?;
    if !window.is_unbounded() {
        match window.classify_ts(ts_ms) {
            TsFilter::Keep => {}
            TsFilter::SkipBeforeStart => return Ok(true),
            TsFilter::PastEnd => return Ok(false),
        }
    }
    let data = obj
        .get("data")
        .and_then(|v| v.as_object())
        .ok_or_else(|| anyhow!("Order-book record has no valid data object"))?;
    let record_type = obj
        .get("type")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Unknown order-book record type"))?;
    let type_code = type_code_from_str(record_type)?;
    let update_id = serde_i64(data.get("u").ok_or_else(|| anyhow!("missing data.u"))?)?;
    let seq = serde_i64(data.get("seq").ok_or_else(|| anyhow!("missing data.seq"))?)?;
    let asks = serde_levels(data.get("a"), "a")?;
    let bids = serde_levels(data.get("b"), "b")?;
    buf.append_row(ts_ms, type_code, update_id, seq, &asks, &bids);
    Ok(true)
}

fn serde_i64(v: &serde_json::Value) -> Result<i64> {
    if let Some(i) = v.as_i64() {
        return Ok(i);
    }
    if let Some(u) = v.as_u64() {
        return Ok(u as i64);
    }
    if let Some(s) = v.as_str() {
        return s.parse().context("parse i64 string");
    }
    bail!("cannot parse i64 from {v}")
}

fn serde_f64(v: &serde_json::Value) -> Result<f64> {
    if let Some(f) = v.as_f64() {
        return Ok(f);
    }
    if let Some(i) = v.as_i64() {
        return Ok(i as f64);
    }
    if let Some(s) = v.as_str() {
        return s.parse().context("parse f64 string");
    }
    bail!("cannot parse f64 from {v}")
}

fn serde_levels(raw: Option<&serde_json::Value>, name: &str) -> Result<Vec<(f64, f64)>> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let list = raw
        .as_array()
        .ok_or_else(|| anyhow!("Order-book field {name:?} must be a list"))?;
    let mut out = Vec::with_capacity(list.len());
    for level in list {
        let pair = level
            .as_array()
            .ok_or_else(|| anyhow!("level in {name} must be [price, volume]"))?;
        if pair.len() < 2 {
            bail!("level in {name} must be [price, volume]");
        }
        out.push((serde_f64(&pair[0])?, serde_f64(&pair[1])?));
    }
    Ok(out)
}

/// `on_line` → `Ok(true)` continue, `Ok(false)` stop file early.
fn for_each_jsonl_line_bytes(
    bytes: &[u8],
    mut on_line: impl FnMut(&[u8]) -> Result<bool>,
) -> Result<()> {
    let mut start = 0usize;
    while start < bytes.len() {
        let rel = memchr(b'\n', &bytes[start..]);
        let (end, next) = match rel {
            Some(r) => (start + r, start + r + 1),
            None => (bytes.len(), bytes.len()),
        };
        let line = &bytes[start..end];
        start = next;
        if line.iter().all(|b| b.is_ascii_whitespace()) {
            continue;
        }
        if !on_line(line)? {
            return Ok(());
        }
    }
    Ok(())
}

/// `on_line` → `Ok(true)` continue, `Ok(false)` stop file early.
fn for_each_jsonl_line<R: Read, F: FnMut(&[u8]) -> Result<bool>>(
    mut stream: R,
    mut on_line: F,
) -> Result<()> {
    let mut leftover = Vec::new();
    let mut buf = vec![0u8; JSONL_READ_CHUNK];
    loop {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            break;
        }
        leftover.extend_from_slice(&buf[..n]);
        let mut start = 0usize;
        while let Some(rel) = memchr(b'\n', &leftover[start..]) {
            let end = start + rel;
            let line = &leftover[start..end];
            if !line.iter().all(|b| b.is_ascii_whitespace()) && !on_line(line)? {
                return Ok(());
            }
            start = end + 1;
        }
        if start > 0 {
            leftover.drain(..start);
        }
    }
    if !leftover.iter().all(|b| b.is_ascii_whitespace()) {
        let _ = on_line(&leftover)?;
    }
    Ok(())
}

fn open_zip_member(path: &Path) -> Result<(ZipArchive<File>, usize)> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut archive = ZipArchive::new(file)?;
    let members: Vec<_> = (0..archive.len())
        .filter(|&i| {
            archive
                .by_index(i)
                .map(|m| !m.is_dir())
                .unwrap_or(false)
        })
        .collect();
    if members.len() != 1 {
        bail!(
            "Expected exactly one file in {:?}, found {}",
            path.file_name(),
            members.len()
        );
    }
    Ok((archive, members[0]))
}

fn newline_ranges_bytes(bytes: &[u8], n_chunks: usize) -> Vec<(usize, usize)> {
    let size = bytes.len();
    if size == 0 {
        return Vec::new();
    }
    let n_chunks = n_chunks.clamp(1, size);
    if n_chunks == 1 {
        return vec![(0, size)];
    }
    let mut ranges = Vec::new();
    let mut start = 0usize;
    for i in 0..n_chunks {
        if i == n_chunks - 1 {
            ranges.push((start, size));
            break;
        }
        let ideal = (size * (i + 1)) / n_chunks;
        let mut end = ideal.min(size);
        if end < size {
            if let Some(rel) = memchr(b'\n', &bytes[end..]) {
                end = end + rel + 1;
            } else {
                end = size;
            }
        }
        if end <= start {
            end = size;
        }
        ranges.push((start, end));
        start = end;
        if start >= size {
            break;
        }
    }
    ranges.into_iter().filter(|(s, e)| e > s).collect()
}

fn parse_bytes_range_known_topic(
    bytes: &[u8],
    topic: Arc<str>,
    window: TimeWindow,
) -> Result<ObPartitionBuffer> {
    let mut buf = ObPartitionBuffer::new(topic);
    buf.reserve_rows(estimate_rows_from_bytes(bytes.len()));
    let mut scratch = Vec::new();
    for_each_jsonl_line_bytes(bytes, |line| {
        ingest_line_known_topic(line, &mut buf, &mut scratch, window)
    })?;
    Ok(buf)
}

fn should_force_sequential_parse(window: TimeWindow) -> bool {
    // Early stop on `ts >= end` requires in-order scan.
    window.end_ms.is_some()
}

fn merge_ordered_buffers(parts: Vec<ObPartitionBuffer>, topic: Arc<str>) -> ObPartitionBuffer {
    let total_rows: usize = parts.iter().map(|p| p.len()).sum();
    let total_asks: usize = parts.iter().map(|p| p.ask_prices.len()).sum();
    let total_bids: usize = parts.iter().map(|p| p.bid_prices.len()).sum();
    let mut out = ObPartitionBuffer::new(topic);
    out.reserve_exact(total_rows, total_asks, total_bids);
    for part in parts {
        out.append_buffer(part);
    }
    out
}

fn progress_style() -> ProgressStyle {
    ProgressStyle::with_template("{spinner:.green} [{bar:30.cyan/blue}] {pos}/{len} {elapsed_precise} {msg}")
        .unwrap()
        .progress_chars("=>-")
}

fn make_progress(len: u64) -> ProgressBar {
    let bar = ProgressBar::new(len);
    bar.set_style(progress_style());
    // UI refresh metric; this function is not called from the parsing loop.
    bar.enable_steady_tick(Duration::from_millis(200));
    bar
}

/// Parallel RG encode (TypedColumnWriter, in-RAM shards).
fn write_buffer_parallel_shards(
    buf: ObPartitionBuffer,
    dest: &Path,
    _schema: Arc<Schema>,
    workers: usize,
    parallel_leaves: bool,
    progress: Option<&ProgressBar>,
) -> Result<usize> {
    let n = buf.len();
    if n == 0 {
        return Ok(0);
    }
    let rg = SPOT_ORDERBOOK_ROWS_PER_GROUP;
    let n_groups = (n + rg - 1) / rg;
    let buf = Arc::new(buf);
    let pool_threads = workers.clamp(1, n_groups.max(1));
    let progress = progress.cloned();

    let shards: Result<Vec<Vec<u8>>> = rayon::ThreadPoolBuilder::new()
        .num_threads(pool_threads)
        .build()
        .context("build shard write pool")?
        .install(|| {
            (0..n_groups)
                .into_par_iter()
                .map(|i| -> Result<Vec<u8>> {
                    let start = i * rg;
                    let end = ((i + 1) * rg).min(n);
                    let ask_base = buf.ask_offsets[start];
                    let bid_base = buf.bid_offsets[start];
                    let ask_offsets: Vec<i32> = buf.ask_offsets[start..=end]
                        .iter()
                        .map(|&o| o - ask_base)
                        .collect();
                    let bid_offsets: Vec<i32> = buf.bid_offsets[start..=end]
                        .iter()
                        .map(|&o| o - bid_base)
                        .collect();
                    let ask_lo = ask_base as usize;
                    let ask_hi = buf.ask_offsets[end] as usize;
                    let bid_lo = bid_base as usize;
                    let bid_hi = buf.bid_offsets[end] as usize;
                    let cols = ObFlatCols {
                        topic: buf.topic.as_ref(),
                        update_type_code: &buf.update_type_code[start..end],
                        exchange_ts_ms: &buf.exchange_ts_ms[start..end],
                        update_id: &buf.update_id[start..end],
                        sequence_number: &buf.sequence_number[start..end],
                        ask_prices: &buf.ask_prices[ask_lo..ask_hi],
                        ask_volumes: &buf.ask_volumes[ask_lo..ask_hi],
                        ask_offsets: &ask_offsets,
                        bid_prices: &buf.bid_prices[bid_lo..bid_hi],
                        bid_volumes: &buf.bid_volumes[bid_lo..bid_hi],
                        bid_offsets: &bid_offsets,
                    };
                    let out = write_ob_row_group_bytes_ex(&cols, parallel_leaves)?;
                    if let Some(ref bar) = progress {
                        bar.inc(1);
                    }
                    Ok(out)
                })
                .collect()
        });

    if let Some(bar) = &progress {
        bar.set_message("concat");
    }
    let total = concat_parquet_bytes(shards?, dest)?;
    if let Some(bar) = &progress {
        bar.inc(1);
    }
    Ok(total)
}

// ── multi-partition streaming (fallback / oversized members) ────────────────

fn ingest_json_line_multipart(
    line: &[u8],
    scratch: &mut Vec<u8>,
    buffers: &mut HashMap<PartKey, ObPartitionBuffer>,
    topics: &mut HashMap<String, Arc<str>>,
    yyyymm_cursor: &mut YyyymmCursorU32,
    default_topic: Option<&Arc<str>>,
    flush_at: usize,
    window: TimeWindow,
    mut on_flush: impl FnMut(PartKey, RecordBatch) -> Result<()>,
) -> Result<bool> {
    // Filename-derived topic (daily zip); yyyymm from cursor for month-boundary safety.
    if let Some(topic) = default_topic {
        let mut tmp = ObPartitionBuffer::new(Arc::clone(topic));
        match try_parse_ob_line_into_buf(line, &mut tmp, window) {
            Ok(false) => return Ok(false),
            Ok(true) if tmp.n == 0 => return Ok(true),
            Ok(true) if tmp.n == 1 => {
                let yyyymm = yyyymm_cursor.of(tmp.exchange_ts_ms[0]);
                let topic = Arc::clone(&tmp.topic);
                let key = PartKey {
                    topic: Arc::clone(&topic),
                    yyyymm,
                };
                let buf = buffers
                    .entry(key.clone())
                    .or_insert_with(|| ObPartitionBuffer::new(Arc::clone(&topic)));
                buf.append_buffer(tmp);
                if buf.len() >= flush_at {
                    let batch = buf.take_batch()?;
                    on_flush(key, batch)?;
                }
                return Ok(true);
            }
            Ok(_) | Err(()) => {}
        }
    }

    scratch.clear();
    scratch.extend_from_slice(line);
    match simd_json::to_borrowed_value(scratch) {
        Ok(v) => ingest_borrowed_multipart(
            &v,
            buffers,
            topics,
            yyyymm_cursor,
            flush_at,
            window,
            on_flush,
        ),
        Err(_) => ingest_serde_multipart(
            line,
            buffers,
            topics,
            yyyymm_cursor,
            flush_at,
            window,
            on_flush,
        ),
    }
}

fn ingest_borrowed_multipart(
    v: &BorrowedValue<'_>,
    buffers: &mut HashMap<PartKey, ObPartitionBuffer>,
    topics: &mut HashMap<String, Arc<str>>,
    yyyymm_cursor: &mut YyyymmCursorU32,
    flush_at: usize,
    window: TimeWindow,
    mut on_flush: impl FnMut(PartKey, RecordBatch) -> Result<()>,
) -> Result<bool> {
    let obj = v
        .as_object()
        .ok_or_else(|| anyhow!("Expected each JSONL line to contain a JSON object"))?;
    let ts_ms = json_i64(
        obj.get("ts")
            .ok_or_else(|| anyhow!("Order-book record has invalid ts"))?,
    )?;
    if !window.is_unbounded() {
        match window.classify_ts(ts_ms) {
            TsFilter::Keep => {}
            TsFilter::SkipBeforeStart => return Ok(true),
            TsFilter::PastEnd => return Ok(false),
        }
    }
    let data = obj
        .get("data")
        .ok_or_else(|| anyhow!("Order-book record has no valid data object"))?;
    let record_type = obj
        .get("type")
        .and_then(|t| t.as_str())
        .ok_or_else(|| anyhow!("Unknown order-book record type"))?;
    let type_code = type_code_from_str(record_type)?;
    let topic_raw = obj
        .get("topic")
        .map(|t| match t {
            BorrowedValue::String(s) => s.to_string(),
            other => other.to_string(),
        })
        .unwrap_or_default();
    let topic = topics
        .entry(topic_raw)
        .or_insert_with_key(|k| Arc::<str>::from(k.as_str()))
        .clone();
    let yyyymm = yyyymm_cursor.of(ts_ms);
    let key = PartKey {
        topic: Arc::clone(&topic),
        yyyymm,
    };
    let buf = buffers
        .entry(key.clone())
        .or_insert_with(|| ObPartitionBuffer::new(Arc::clone(&topic)));
    buf.append_from_borrowed(ts_ms, type_code, data)?;
    if buf.len() >= flush_at {
        let batch = buf.take_batch()?;
        on_flush(key, batch)?;
    }
    Ok(true)
}

fn ingest_serde_multipart(
    line: &[u8],
    buffers: &mut HashMap<PartKey, ObPartitionBuffer>,
    topics: &mut HashMap<String, Arc<str>>,
    yyyymm_cursor: &mut YyyymmCursorU32,
    flush_at: usize,
    window: TimeWindow,
    mut on_flush: impl FnMut(PartKey, RecordBatch) -> Result<()>,
) -> Result<bool> {
    let record: serde_json::Value = serde_json::from_slice(line).context("json parse")?;
    let obj = record
        .as_object()
        .ok_or_else(|| anyhow!("Expected each JSONL line to contain a JSON object"))?;
    let ts_ms = obj
        .get("ts")
        .and_then(|v| v.as_i64())
        .ok_or_else(|| anyhow!("Order-book record has invalid ts"))?;
    if !window.is_unbounded() {
        match window.classify_ts(ts_ms) {
            TsFilter::Keep => {}
            TsFilter::SkipBeforeStart => return Ok(true),
            TsFilter::PastEnd => return Ok(false),
        }
    }
    let data = obj
        .get("data")
        .and_then(|v| v.as_object())
        .ok_or_else(|| anyhow!("Order-book record has no valid data object"))?;
    let record_type = obj
        .get("type")
        .and_then(|v| v.as_str())
        .ok_or_else(|| anyhow!("Unknown order-book record type"))?;
    let type_code = type_code_from_str(record_type)?;
    let topic_raw = obj
        .get("topic")
        .map(|v| match v {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        })
        .unwrap_or_default();
    let topic = topics
        .entry(topic_raw)
        .or_insert_with_key(|k| Arc::<str>::from(k.as_str()))
        .clone();
    let yyyymm = yyyymm_cursor.of(ts_ms);
    let key = PartKey {
        topic: Arc::clone(&topic),
        yyyymm,
    };
    let update_id = serde_i64(data.get("u").ok_or_else(|| anyhow!("missing data.u"))?)?;
    let seq = serde_i64(data.get("seq").ok_or_else(|| anyhow!("missing data.seq"))?)?;
    let asks = serde_levels(data.get("a"), "a")?;
    let bids = serde_levels(data.get("b"), "b")?;
    let buf = buffers
        .entry(key.clone())
        .or_insert_with(|| ObPartitionBuffer::new(Arc::clone(&topic)));
    buf.append_row(ts_ms, type_code, update_id, seq, &asks, &bids);
    if buf.len() >= flush_at {
        let batch = buf.take_batch()?;
        on_flush(key, batch)?;
    }
    Ok(true)
}

fn stream_ingest_to_sinks<R: Read>(
    stream: R,
    source_stem: &str,
    default_topic: Option<Arc<str>>,
    flush_at: usize,
    window: TimeWindow,
) -> Result<(usize, Vec<PathBuf>)> {
    let mut buffers: HashMap<PartKey, ObPartitionBuffer> = HashMap::new();
    let mut topics: HashMap<String, Arc<str>> = HashMap::new();
    let mut sinks: HashMap<PartKey, ParquetSink> = HashMap::new();
    let mut yyyymm_cursor = YyyymmCursorU32::new();
    let mut total = 0usize;
    let schema = spot_orderbook_schema();

    let result = (|| -> Result<(usize, Vec<PathBuf>)> {
        let mut scratch = Vec::new();
        for_each_jsonl_line(stream, |line| {
            ingest_json_line_multipart(
                line,
                &mut scratch,
                &mut buffers,
                &mut topics,
                &mut yyyymm_cursor,
                default_topic.as_ref(),
                flush_at,
                window,
                |key, batch| {
                    let sink = sinks.entry(key.clone()).or_insert_with(|| {
                        let out = dest_for_partition(key.topic.as_ref(), key.yyyymm, source_stem);
                        ParquetSink::new_assume_sorted_with_rg(
                            out,
                            schema.clone(),
                            SPOT_ORDERBOOK_SORT_BY,
                            flush_at,
                        )
                    });
                    total += sink.write_row_group(batch)?;
                    Ok(())
                },
            )
        })?;

        let keys: Vec<_> = buffers.keys().cloned().collect();
        for key in keys {
            if let Some(buf) = buffers.remove(&key) {
                if buf.len() > 0 {
                    let sink = sinks.entry(key.clone()).or_insert_with(|| {
                        let out = dest_for_partition(key.topic.as_ref(), key.yyyymm, source_stem);
                        ParquetSink::new_assume_sorted_with_rg(
                            out,
                            schema.clone(),
                            SPOT_ORDERBOOK_SORT_BY,
                            flush_at,
                        )
                    });
                    total += sink.write_row_group(buf.into_batch()?)?;
                }
            }
        }

        let mut written = Vec::new();
        for (_, sink) in sinks.drain() {
            if let Some(path) = sink.close()? {
                written.push(path);
            }
        }
        Ok((total, written))
    })();

    if result.is_err() {
        for (_, sink) in sinks {
            sink.abort();
        }
    }
    result
}

fn extract_from_zip_streaming(
    path: &Path,
    source_stem: &str,
    topic: Option<Arc<str>>,
    flush_at: usize,
    window: TimeWindow,
) -> Result<(usize, Vec<PathBuf>)> {
    let (mut archive, idx) = open_zip_member(path)?;
    let member = archive.by_index(idx)?;
    let reader = BufReader::with_capacity(JSONL_READ_CHUNK, member);
    stream_ingest_to_sinks(reader, source_stem, topic, flush_at, window)
}

/// Single-thread: libdeflate → fast parse → sink with RG flush.
fn extract_from_bytes_single_ex(
    bytes: &[u8],
    topic: Arc<str>,
    yyyymm: u32,
    source_stem: &str,
    parallel_leaves: bool,
    window: TimeWindow,
    progress: Option<&ProgressBar>,
) -> Result<usize> {
    let dest = dest_for_partition(topic.as_ref(), yyyymm, source_stem);
    if let Some(bar) = progress {
        bar.set_message("parse");
    }
    let buf = parse_bytes_range_known_topic(bytes, topic, window)?;
    if buf.len() == 0 {
        if let Some(bar) = progress {
            bar.inc(1);
        }
        return Ok(0);
    }
    if let Some(bar) = progress {
        let n_groups =
            (buf.len() + SPOT_ORDERBOOK_ROWS_PER_GROUP - 1) / SPOT_ORDERBOOK_ROWS_PER_GROUP;
        // Remaining: parse tick + write RGs + concat. Inflate was a prior step/message.
        let pos = bar.position();
        bar.set_length(pos + 1 + n_groups as u64 + 1);
        bar.inc(1);
        bar.set_message("write");
    }
    let schema = Arc::new(spot_orderbook_schema());
    write_buffer_parallel_shards(buf, &dest, schema, 1, parallel_leaves, progress)
}

fn prepare_extract(path: &Path, force: bool) -> Result<Option<(Arc<str>, u32, String, Vec<PathBuf>)>> {
    let (topic, yyyymm, stem) = file_meta(path)?;
    let lake_root = resolve_lake_root();
    let expected = expected_ob_paths(path, &stem);
    if force {
        remove_source_outputs(&lake_root, &stem, &expected);
    } else if source_already_extracted(&lake_root, &stem, &expected) {
        return Ok(None);
    }
    Ok(Some((topic, yyyymm, stem, expected)))
}

fn ob_file_row_window(path: &Path, window: TimeWindow) -> TimeWindow {
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let coverage = parse_orderbook_filename(name)
        .ok()
        .and_then(|(y, m, d, _, _)| utc_day_range_ms(y, m as u32, d as u32).ok());
    window.row_filter_for_coverage(coverage)
}

fn extract_file(
    path: &Path,
    force: bool,
    parallel_leaves: bool,
    window: TimeWindow,
    progress: Option<&ProgressBar>,
) -> Result<usize> {
    let Some((topic, yyyymm, stem, _)) = prepare_extract(path, force)? else {
        return Ok(0);
    };
    let flush_at = SPOT_ORDERBOOK_ROWS_PER_GROUP;
    let row_window = ob_file_row_window(path, window);

    if let Some(bar) = progress {
        bar.set_message("inflate");
    }
    match inflate_zip_member_libdeflate(path, MAX_IN_MEMORY_JSONL) {
        Ok(bytes) => extract_from_bytes_single_ex(
            &bytes,
            topic,
            yyyymm,
            &stem,
            parallel_leaves,
            row_window,
            progress,
        ),
        Err(_) => {
            if let Some(bar) = progress {
                bar.set_message("stream");
            }
            let (total, _) =
                extract_from_zip_streaming(path, &stem, Some(topic), flush_at, row_window)?;
            Ok(total)
        }
    }
}

/// Within-file parallel: libdeflate → parse ranges → merge → parallel RG shards → concat.
fn extract_file_parallel(
    path: &Path,
    force: bool,
    workers: usize,
    window: TimeWindow,
    progress: Option<&ProgressBar>,
) -> Result<usize> {
    let row_window_peek = ob_file_row_window(path, window);
    // With `--end`, scan in order so `ts >= end` can stop the file early.
    let workers = if should_force_sequential_parse(row_window_peek) {
        1
    } else {
        workers.max(1)
    };
    if workers == 1 {
        return extract_file(path, force, true, window, progress);
    }
    let Some((topic, yyyymm, stem, _)) = prepare_extract(path, force)? else {
        return Ok(0);
    };
    let flush_at = SPOT_ORDERBOOK_ROWS_PER_GROUP;
    let row_window = ob_file_row_window(path, window);

    if let Some(bar) = progress {
        bar.set_message("inflate");
    }
    let t0 = Instant::now();
    let bytes = match inflate_zip_member_libdeflate(path, MAX_IN_MEMORY_JSONL) {
        Ok(b) => b,
        Err(_) => {
            let (total, _) = extract_from_zip_streaming(
                path,
                &stem,
                Some(Arc::clone(&topic)),
                flush_at,
                row_window,
            )?;
            return Ok(total);
        }
    };
    let t_inflate = t0.elapsed();

    // Prefer enough chunks that each is unlikely to exceed one RG alone, but at least `workers`.
    let est_rows = estimate_rows_from_bytes(bytes.len());
    let n_chunks = workers.max(1).max((est_rows / flush_at).max(1));
    let ranges = newline_ranges_bytes(&bytes, n_chunks);
    if ranges.is_empty() {
        return Ok(0);
    }

    // Steps: inflate + parse chunks + merge + write RGs(est) + concat.
    let est_groups = (est_rows + flush_at - 1) / flush_at;
    if let Some(bar) = progress {
        bar.set_length((1 + ranges.len() + 1 + est_groups.max(1) + 1) as u64);
        bar.set_position(1);
        bar.set_message("parse");
    }

    let t1 = Instant::now();
    let bytes_ref = &bytes;
    let topic_for_parse = Arc::clone(&topic);
    let progress_parse = progress.cloned();
    let parts: Result<Vec<ObPartitionBuffer>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(ranges.len());
        for &(s, e) in &ranges {
            let topic = Arc::clone(&topic_for_parse);
            let bar = progress_parse.clone();
            handles.push(scope.spawn(move || {
                let out = parse_bytes_range_known_topic(&bytes_ref[s..e], topic, row_window);
                if let Some(ref bar) = bar {
                    bar.inc(1);
                }
                out
            }));
        }
        let mut out = Vec::with_capacity(handles.len());
        for h in handles {
            out.push(
                h.join()
                    .map_err(|_| anyhow!("parse worker panicked"))??,
            );
        }
        Ok(out)
    });
    let parts = parts?;
    let t_parse = t1.elapsed();

    if let Some(bar) = progress {
        bar.set_message("merge");
    }
    let t2 = Instant::now();
    let merged = merge_ordered_buffers(parts, Arc::clone(&topic));
    let t_merge = t2.elapsed();
    if let Some(bar) = progress {
        bar.inc(1);
    }
    if merged.len() == 0 {
        return Ok(0);
    }

    // Fix length now that we know exact RG count.
    let n_groups = (merged.len() + flush_at - 1) / flush_at;
    if let Some(bar) = progress {
        let parse_done = 1 + ranges.len() + 1; // inflate + chunks + merge
        bar.set_length((parse_done + n_groups + 1) as u64);
        bar.set_position(parse_done as u64);
        bar.set_message("write");
    }

    let dest = dest_for_partition(topic.as_ref(), yyyymm, &stem);
    let schema = Arc::new(spot_orderbook_schema());
    let t3 = Instant::now();
    // RG-parallel + leaf-parallel is best for a single busy file on ≥4 cores.
    let total = write_buffer_parallel_shards(merged, &dest, schema, workers, true, progress)?;
    let t_write = t3.elapsed();
    if std::env::var_os("EXTRACT_OB_PERF").is_some() {
        eprintln!(
            "PERF inflate={:.3}s parse={:.3}s merge={:.3}s write+concat={:.3}s rows={} workers={}",
            t_inflate.as_secs_f64(),
            t_parse.as_secs_f64(),
            t_merge.as_secs_f64(),
            t_write.as_secs_f64(),
            total,
            workers
        );
    }
    Ok(total)
}

/// Extract parquet for the given [`RequestedFile`] jobs.
///
/// No directory scanning / coverage checks — Python owns those. Duplicate paths
/// are coalesced (whole-file wins, else bounding time window).
pub fn run_extract(
    files: &[RequestedFile],
    workers: usize,
    force: bool,
    quiet: bool,
) -> Result<ExtractStats> {
    load_dotenv();
    if workers < 1 {
        bail!("workers must be >= 1");
    }
    let jobs = coalesce_requested_files(files)?;
    if jobs.is_empty() {
        return Ok(ExtractStats::default());
    }
    register_requested_outputs(&jobs)?;

    let parallel_mode = if jobs.len() == 1 && workers > 1 {
        "within-file"
    } else {
        "across-files"
    };
    let workers_planned = if parallel_mode == "within-file" {
        workers
    } else {
        workers.min(jobs.len())
    };

    if !quiet {
        let lake = resolve_lake_root();
        let mut cfg = BTreeMap::new();
        cfg.insert("schema", "SPOT_ORDERBOOK_SCHEMA".into());
        cfg.insert("parquet_root", PARQUET_ROOT.into());
        cfg.insert("sort_by", format!("{SPOT_ORDERBOOK_SORT_BY:?}"));
        cfg.insert(
            "rows_per_group",
            format!("{SPOT_ORDERBOOK_ROWS_PER_GROUP} (SPOT_ORDERBOOK_ROWS_PER_GROUP)"),
        );
        cfg.insert("lake", lake.display().to_string());
        cfg.insert("workers", workers_planned.to_string());
        cfg.insert("parallel", parallel_mode.into());
        cfg.insert("force", force.to_string());
        cfg.insert("files", jobs.len().to_string());
        cfg.insert("compression", format!("zstd:{ZSTD_LEVEL}"));
        cfg.insert("inflate", "libdeflate".into());
        print_run_config("extract_ob", &cfg);
    }

    let started = Instant::now();
    let mut rows = 0usize;
    let workers_used;

    if jobs.len() == 1 && workers > 1 {
        workers_used = workers;
        let (ref path, window) = jobs[0];
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        let bar = make_progress(4);
        if !quiet {
            bar.set_message(format!("{name}: inflate"));
        }
        let progress = if quiet { None } else { Some(&bar) };
        let count = extract_file_parallel(path, force, workers, window, progress)?;
        rows += count;
        if !quiet {
            let elapsed = started.elapsed().as_secs_f64().max(1e-9);
            bar.finish_with_message(format!(
                "{name}: {count} rows | {:.0} rows/s | {elapsed:.1}s",
                rows as f64 / elapsed
            ));
        }
    } else if jobs.len() == 1 {
        workers_used = 1;
        let (ref path, window) = jobs[0];
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        let bar = make_progress(4);
        if !quiet {
            bar.set_message(format!("{name}: inflate"));
        }
        let progress = if quiet { None } else { Some(&bar) };
        let count = extract_file(path, force, true, window, progress)?;
        rows += count;
        if !quiet {
            let elapsed = started.elapsed().as_secs_f64().max(1e-9);
            bar.finish_with_message(format!(
                "{name}: {count} rows | {:.0} rows/s | {elapsed:.1}s",
                rows as f64 / elapsed
            ));
        }
    } else {
        workers_used = workers.min(jobs.len()).max(1);
        let bar = make_progress(jobs.len() as u64);
        let results: Vec<Result<(String, usize)>> = if workers_used == 1 {
            jobs.iter()
                .map(|(path, window)| {
                    let name = path
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("")
                        .to_string();
                    if !quiet {
                        bar.set_message(format!("{name}"));
                    }
                    let count = extract_file(path, force, true, *window, None)?;
                    if !quiet {
                        bar.inc(1);
                    }
                    Ok((name, count))
                })
                .collect()
        } else {
            let bar = bar.clone();
            rayon::ThreadPoolBuilder::new()
                .num_threads(workers_used)
                .build()
                .unwrap()
                .install(|| {
                    jobs.par_iter()
                        .map(|(path, window)| {
                            let name = path
                                .file_name()
                                .and_then(|n| n.to_str())
                                .unwrap_or("")
                                .to_string();
                            let count = extract_file(path, force, false, *window, None)?;
                            if !quiet {
                                bar.inc(1);
                                bar.set_message(name.clone());
                            }
                            Ok((name, count))
                        })
                        .collect()
                })
        };
        for r in results {
            let (_name, count) = r?;
            rows += count;
        }
        if !quiet {
            let elapsed = started.elapsed().as_secs_f64().max(1e-9);
            bar.finish_with_message(format!(
                "{rows} rows | {:.0} rows/s | {elapsed:.1}s",
                rows as f64 / elapsed
            ));
        }
    }

    publish_chunk_parquets()?;

    if !quiet {
        let elapsed = started.elapsed().as_secs_f64().max(1e-9);
        println!(
            "Extracted {rows} rows from {} files ({:.0} rows/s, workers={workers_used}) -> {}",
            jobs.len(),
            rows as f64 / elapsed,
            resolve_lake_root().display()
        );
    }
    Ok(ExtractStats {
        rows,
        files: jobs.len(),
        workers_used,
    })
}

/// Build [`RequestedFile`] jobs from a directory scan (CLI helper).
pub fn requested_files_from_folder(
    folder: &Path,
    window: TimeWindow,
    symbols: Option<&std::collections::HashSet<String>>,
    max_files: Option<usize>,
) -> Result<Vec<RequestedFile>> {
    let mut names: Vec<_> = fs::read_dir(folder)?
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .filter(|n| n.ends_with(".data.zip"))
        .collect();
    names.sort();

    let mut selected = Vec::new();
    for name in names {
        let Ok((year, month, day, symbol, _)) = parse_orderbook_filename(&name) else {
            continue;
        };
        if let Some(set) = symbols {
            if !set.contains(&symbol.to_ascii_uppercase()) {
                continue;
            }
        }
        let coverage = utc_day_range_ms(year, month as u32, day as u32).ok();
        if let Some((lo, hi)) = coverage {
            if !window.overlaps_range(lo, hi) {
                continue;
            }
        }
        let path = folder.join(name);
        let row_window = window.row_filter_for_coverage(coverage);
        let rf = if row_window.is_unbounded() {
            RequestedFile::whole(path)
        } else {
            RequestedFile::new(path, true, row_window.start_ms, row_window.end_ms)?
        };
        selected.push(rf);
        if let Some(max) = max_files {
            if selected.len() >= max {
                break;
            }
        }
    }
    Ok(selected)
}

   