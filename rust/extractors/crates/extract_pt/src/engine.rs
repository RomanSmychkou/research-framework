//! Extract historical spot trades (*.csv.gz) into Hive-style Parquet.

use anyhow::{anyhow, bail, Context, Result};
use arrow::array::Float64Array;
use arrow::record_batch::RecordBatch;
use flate2::read::MultiGzDecoder;
use hive_parquet::{
    coalesce_requested_files, constant_dictionary_array_i8, dictionary_from_codes_owned,
    finalize_parquet_shards, hive_partition_dir, inflate_gzip_file_libdeflate, load_dotenv,
    ms_to_utc_us_array_owned, print_run_config, remove_source_outputs, requested_file_parquet_path,
    source_already_extracted, spot_trades_schema, unique_staging_path, utc_day_range_ms,
    utc_month_range_ms, yyyymm_from_ms, yyyymm_u32_from_ms, ParquetSink, RequestedFile, TimeWindow,
    TsFilter, SIDE_LABELS, PARQUET_ROOT, SPOT_TRADES_ROWS_PER_GROUP, SPOT_TRADES_SORT_BY, ZSTD_LEVEL,
};
use indicatif::{ProgressBar, ProgressStyle};
use memchr::memchr;
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};

/// Result of a batch extract over [`RequestedFile`] jobs.
#[derive(Clone, Debug, Default)]
pub struct ExtractStats {
    pub rows: usize,
    pub files: usize,
    pub workers_used: usize,
}

/// Keep fully-decoded CSV in RAM up to this size for within-file parallel / libdeflate path.
const MAX_IN_MEMORY_CSV: u64 = 2 << 30; // 2 GiB
const CSV_READ_CHUNK: usize = 8 << 20;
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
        let dest = requested_file_parquet_path(file, "pt")?;
        let shard = unique_staging_path(&format!("pt-{stem}"));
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
/// Rough average bytes per trade row (reserve heuristic).
const AVG_BYTES_PER_ROW: usize = 48;

#[derive(Clone, Copy)]
struct ColIdx {
    ts: usize,
    price: usize,
    volume: usize,
    side: usize,
    n_cols: usize,
}

struct PtPartitionBuffer {
    symbol: Arc<str>,
    ts_ms: Vec<i64>,
    price: Vec<f64>,
    quantity: Vec<f64>,
    side: Vec<i8>,
}

impl PtPartitionBuffer {
    fn new(symbol: Arc<str>) -> Self {
        Self {
            symbol,
            ts_ms: Vec::new(),
            price: Vec::new(),
            quantity: Vec::new(),
            side: Vec::new(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.ts_ms.len()
    }

    fn reserve_rows(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        self.ts_ms.reserve(n);
        self.price.reserve(n);
        self.quantity.reserve(n);
        self.side.reserve(n);
    }

    fn reserve_exact(&mut self, n: usize) {
        self.ts_ms.reserve(n);
        self.price.reserve(n);
        self.quantity.reserve(n);
        self.side.reserve(n);
    }

    fn append_buffer(&mut self, other: PtPartitionBuffer) {
        if other.ts_ms.is_empty() {
            return;
        }
        self.ts_ms.extend_from_slice(&other.ts_ms);
        self.price.extend_from_slice(&other.price);
        self.quantity.extend_from_slice(&other.quantity);
        self.side.extend_from_slice(&other.side);
    }

    /// Move buffers into an Arrow batch (zero-copy from Vecs).
    fn into_batch(mut self) -> Result<RecordBatch> {
        let n = self.ts_ms.len();
        if n == 0 {
            bail!("into_batch on empty buffer");
        }
        let schema = spot_trades_schema();
        let ts = std::mem::take(&mut self.ts_ms);
        let prices = std::mem::take(&mut self.price);
        let qtys = std::mem::take(&mut self.quantity);
        let sides = std::mem::take(&mut self.side);
        RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(ms_to_utc_us_array_owned(ts)),
                Arc::new(constant_dictionary_array_i8(self.symbol.as_ref(), n)),
                Arc::new(Float64Array::from(prices)),
                Arc::new(Float64Array::from(qtys)),
                Arc::new(dictionary_from_codes_owned(sides, SIDE_LABELS)),
            ],
        )
        .map_err(Into::into)
    }
}

#[inline]
fn estimate_rows_from_bytes(nbytes: usize) -> usize {
    (nbytes / AVG_BYTES_PER_ROW).max(64)
}

#[inline]
fn parse_i64_bytes(s: &[u8]) -> Result<i64, ()> {
    lexical_core::parse::<i64>(s).map_err(|_| ())
}

#[inline]
fn parse_f64_bytes(s: &[u8]) -> Result<f64, ()> {
    lexical_core::parse::<f64>(s).map_err(|_| ())
}

#[inline]
fn normalize_side_bytes(raw: &[u8]) -> Result<i8, ()> {
    let mut i = 0usize;
    let mut j = raw.len();
    while i < j && raw[i].is_ascii_whitespace() {
        i += 1;
    }
    while j > i && raw[j - 1].is_ascii_whitespace() {
        j -= 1;
    }
    let s = &raw[i..j];
    if s.len() > 8 {
        return Err(());
    }
    let mut buf = [0u8; 8];
    for (k, &b) in s.iter().enumerate() {
        buf[k] = b.to_ascii_lowercase();
    }
    match &buf[..s.len()] {
        b"buy" | b"b" => Ok(0),
        b"sell" | b"s" => Ok(1),
        _ => Err(()),
    }
}

/// Split a simple CSV line on commas (no quoted-field support on the hot path).
/// Returns number of fields written into `out` (capped at `out.len()`).
#[inline]
fn split_fields_n<'a>(line: &'a [u8], out: &mut [&'a [u8]]) -> usize {
    let mut n = 0usize;
    let mut start = 0usize;
    for i in 0..line.len() {
        if line[i] == b',' {
            if n >= out.len() {
                return n;
            }
            out[n] = &line[start..i];
            n += 1;
            start = i + 1;
        }
    }
    if n < out.len() {
        out[n] = &line[start..];
        n += 1;
    }
    n
}

fn trim_cr(line: &[u8]) -> &[u8] {
    if line.last() == Some(&b'\r') {
        &line[..line.len() - 1]
    } else {
        line
    }
}

#[inline]
fn trim_ascii(s: &[u8]) -> &[u8] {
    let mut i = 0usize;
    let mut j = s.len();
    while i < j && s[i].is_ascii_whitespace() {
        i += 1;
    }
    while j > i && s[j - 1].is_ascii_whitespace() {
        j -= 1;
    }
    &s[i..j]
}

fn parse_header_cols(header: &[u8]) -> Result<ColIdx> {
    let header = trim_cr(header);
    let mut slots: [&[u8]; 16] = [&[]; 16];
    let n = split_fields_n(header, &mut slots);
    let fields = &slots[..n];
    let mut ts = None;
    let mut price = None;
    let mut volume = None;
    let mut side = None;
    for (i, f) in fields.iter().enumerate() {
        let name = std::str::from_utf8(f).unwrap_or("").trim();
        match name {
            "timestamp" => ts = Some(i),
            "price" => price = Some(i),
            "volume" => volume = Some(i),
            "side" => side = Some(i),
            _ => {}
        }
    }
    Ok(ColIdx {
        ts: ts.ok_or_else(|| anyhow!("missing timestamp column"))?,
        price: price.ok_or_else(|| anyhow!("missing price column"))?,
        volume: volume.ok_or_else(|| anyhow!("missing volume column"))?,
        side: side.ok_or_else(|| anyhow!("missing side column"))?,
        n_cols: n,
    })
}

/// Parse one trade CSV line into `buf`.
///
/// Returns `Ok(true)` to keep scanning, `Ok(false)` when `ts >= end` (sorted file ⇒ stop),
/// `Err(())` on malformed lines. `window` should already be `row_filter_for_coverage`.
#[inline]
fn try_parse_trade_line(
    line: &[u8],
    cols: ColIdx,
    window: TimeWindow,
    buf: &mut PtPartitionBuffer,
) -> Result<bool, ()> {
    let line = trim_cr(line);
    if line.is_empty() {
        return Ok(true);
    }
    let mut slots: [&[u8]; 16] = [&[]; 16];
    let n = split_fields_n(line, &mut slots);
    if n < cols.n_cols {
        return Err(());
    }
    let fields = &slots[..n];
    let ts_ms = parse_i64_bytes(trim_ascii(fields[cols.ts]))?;
    if !window.is_unbounded() {
        match window.classify_ts(ts_ms) {
            TsFilter::Keep => {}
            TsFilter::SkipBeforeStart => return Ok(true),
            TsFilter::PastEnd => return Ok(false),
        }
    }
    let price = parse_f64_bytes(trim_ascii(fields[cols.price]))?;
    let quantity = parse_f64_bytes(trim_ascii(fields[cols.volume]))?;
    let side = normalize_side_bytes(fields[cols.side])?;
    buf.ts_ms.push(ts_ms);
    buf.price.push(price);
    buf.quantity.push(quantity);
    buf.side.push(side);
    Ok(true)
}

fn parse_symbol(path: &Path) -> Result<String> {
    let name = path
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or_else(|| anyhow!("bad path"))?;
    let stem = name
        .strip_suffix(".csv.gz")
        .ok_or_else(|| anyhow!("expected *.csv.gz, got: {name}"))?;
    // SYMBOL-YYYY-MM
    if let Some((sym, rest)) = stem.rsplit_once('-') {
        if rest.len() == 2 && rest.bytes().all(|b| b.is_ascii_digit()) {
            if let Some((sym2, year)) = sym.rsplit_once('-') {
                if year.len() == 4 && year.bytes().all(|b| b.is_ascii_digit()) && !sym2.is_empty()
                {
                    return Ok(sym2.to_string());
                }
            }
        }
    }
    // SYMBOL_YYYY-MM-DD
    if let Some((sym, date)) = stem.rsplit_once('_') {
        let parts: Vec<_> = date.split('-').collect();
        if parts.len() == 3
            && parts[0].len() == 4
            && parts[1].len() == 2
            && parts[2].len() == 2
            && parts.iter().all(|p| p.bytes().all(|b| b.is_ascii_digit()))
            && !sym.is_empty()
        {
            return Ok(sym.to_string());
        }
    }
    bail!("File name must match SYMBOL-YYYY-MM.csv.gz or SYMBOL_YYYY-MM-DD.csv.gz, got: {name}");
}

fn source_stem(path: &Path) -> String {
    let name = path.file_name().and_then(|s| s.to_str()).unwrap_or("");
    if let Some(stem) = name.strip_suffix(".csv.gz") {
        stem.to_string()
    } else {
        path.file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_string()
    }
}

/// Coverage of a PT source stem as half-open `[start_ms, end_ms)`, if parseable.
fn pt_stem_coverage_ms(stem: &str) -> Option<(i64, i64)> {
    // SYMBOL-YYYY-MM
    if let Some((sym_year, month)) = stem.rsplit_once('-') {
        if month.len() == 2 && month.bytes().all(|b| b.is_ascii_digit()) {
            if let Some((_sym, year)) = sym_year.rsplit_once('-') {
                if year.len() == 4 && year.bytes().all(|b| b.is_ascii_digit()) {
                    let y: i32 = year.parse().ok()?;
                    let m: u32 = month.parse().ok()?;
                    return utc_month_range_ms(y, m).ok();
                }
            }
        }
    }
    // SYMBOL_YYYY-MM-DD
    if let Some((_sym, date)) = stem.rsplit_once('_') {
        let parts: Vec<_> = date.split('-').collect();
        if parts.len() == 3
            && parts[0].len() == 4
            && parts[1].len() == 2
            && parts[2].len() == 2
            && parts.iter().all(|p| p.bytes().all(|b| b.is_ascii_digit()))
        {
            let y: i32 = parts[0].parse().ok()?;
            let m: u32 = parts[1].parse().ok()?;
            let d: u32 = parts[2].parse().ok()?;
            return utc_day_range_ms(y, m, d).ok();
        }
    }
    None
}

fn resolve_lake_root() -> PathBuf {
    let sample = hive_partition_dir(
        PARQUET_ROOT,
        &[("symbol", "_"), ("YYYYMM", "000000")],
    );
    sample
        .parent()
        .and_then(|p| p.parent())
        .map(|p| p.to_path_buf())
        .unwrap_or(sample)
}

fn expected_pt_paths(_path: &Path, source_stem: &str, _symbol: &str) -> Vec<PathBuf> {
    requested_final(source_stem).into_iter().collect()
}

fn dest_for_partition(symbol: &str, yyyymm: &str, stem: &str) -> PathBuf {
    let _ = (symbol, yyyymm);
    requested_output(stem).expect("requested output registered before extraction")
}

/// `on_line` returns `Ok(true)` to continue, `Ok(false)` to stop the file early.
fn for_each_csv_line_bytes(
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
        if !on_line(line)? {
            return Ok(());
        }
    }
    Ok(())
}

/// `on_line` returns `Ok(true)` to continue, `Ok(false)` to stop the file early.
fn for_each_csv_line<R: Read, F: FnMut(&[u8]) -> Result<bool>>(
    mut stream: R,
    mut on_line: F,
) -> Result<()> {
    let mut leftover = Vec::new();
    let mut buf = vec![0u8; CSV_READ_CHUNK];
    loop {
        let n = stream.read(&mut buf)?;
        if n == 0 {
            break;
        }
        leftover.extend_from_slice(&buf[..n]);
        let mut start = 0usize;
        while let Some(rel) = memchr(b'\n', &leftover[start..]) {
            let end = start + rel;
            if !on_line(&leftover[start..end])? {
                return Ok(());
            }
            start = end + 1;
        }
        if start > 0 {
            leftover.drain(..start);
        }
    }
    if !leftover.is_empty() {
        let _ = on_line(&leftover)?;
    }
    Ok(())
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

fn skip_header_offset(bytes: &[u8]) -> Result<(ColIdx, usize)> {
    let rel = memchr(b'\n', bytes).ok_or_else(|| anyhow!("CSV missing header newline"))?;
    let cols = parse_header_cols(&bytes[..rel])?;
    Ok((cols, rel + 1))
}

fn parse_bytes_range(
    bytes: &[u8],
    cols: ColIdx,
    window: TimeWindow,
    symbol: Arc<str>,
) -> Result<PtPartitionBuffer> {
    let mut buf = PtPartitionBuffer::new(symbol);
    buf.reserve_rows(estimate_rows_from_bytes(bytes.len()));
    for_each_csv_line_bytes(bytes, |line| {
        match try_parse_trade_line(line, cols, window, &mut buf) {
            Ok(cont) => Ok(cont),
            Err(()) => {
                let preview = String::from_utf8_lossy(line);
                bail!("failed to parse trade line: {preview}");
            }
        }
    })?;
    Ok(buf)
}

fn merge_ordered_buffers(parts: Vec<PtPartitionBuffer>, symbol: Arc<str>) -> PtPartitionBuffer {
    let total: usize = parts.iter().map(|p| p.len()).sum();
    let mut out = PtPartitionBuffer::new(symbol);
    out.reserve_exact(total);
    for part in parts {
        out.append_buffer(part);
    }
    out
}

fn inflate_csv_gz(path: &Path) -> Result<Vec<u8>> {
    match inflate_gzip_file_libdeflate(path, MAX_IN_MEMORY_CSV) {
        Ok(b) => Ok(b),
        Err(_) => {
            let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
            let mut decoder = MultiGzDecoder::new(BufReader::new(file));
            let mut out = Vec::new();
            decoder
                .read_to_end(&mut out)
                .with_context(|| format!("gzip decode {}", path.display()))?;
            if out.len() as u64 > MAX_IN_MEMORY_CSV {
                bail!("decoded CSV too large ({} bytes)", out.len());
            }
            Ok(out)
        }
    }
}

fn write_buffer(buf: PtPartitionBuffer, dest: PathBuf) -> Result<usize> {
    if buf.len() == 0 {
        return Ok(0);
    }
    let schema = spot_trades_schema();
    let mut sink = ParquetSink::new_assume_sorted_with_rg(
        dest,
        schema,
        SPOT_TRADES_SORT_BY,
        SPOT_TRADES_ROWS_PER_GROUP,
    );
    let n = buf.len();
    let batch = buf.into_batch()?;
    let written = sink.write_table(batch, Some(SPOT_TRADES_ROWS_PER_GROUP))?;
    sink.close()?;
    debug_assert_eq!(written, n);
    Ok(written)
}

fn partition_and_write(buf: PtPartitionBuffer, stem: &str) -> Result<usize> {
    if buf.len() == 0 {
        return Ok(0);
    }
    let ym0 = yyyymm_u32_from_ms(buf.ts_ms[0]);
    let ym1 = yyyymm_u32_from_ms(buf.ts_ms[buf.len() - 1]);
    if ym0 == ym1 {
        let yyyymm = format!("{ym0:06}");
        let dest = dest_for_partition(buf.symbol.as_ref(), &yyyymm, stem);
        return write_buffer(buf, dest);
    }
    // Rare: month boundary inside one file — split by YYYYMM preserving order.
    let symbol = Arc::clone(&buf.symbol);
    let mut map: BTreeMap<u32, PtPartitionBuffer> = BTreeMap::new();
    for i in 0..buf.len() {
        let ym = yyyymm_u32_from_ms(buf.ts_ms[i]);
        let part = map
            .entry(ym)
            .or_insert_with(|| PtPartitionBuffer::new(Arc::clone(&symbol)));
        part.ts_ms.push(buf.ts_ms[i]);
        part.price.push(buf.price[i]);
        part.quantity.push(buf.quantity[i]);
        part.side.push(buf.side[i]);
    }
    let mut total = 0usize;
    for (ym, part) in map {
        let yyyymm = format!("{ym:06}");
        let dest = dest_for_partition(symbol.as_ref(), &yyyymm, stem);
        total += write_buffer(part, dest)?;
    }
    Ok(total)
}

fn extract_from_bytes(
    bytes: &[u8],
    symbol: Arc<str>,
    stem: &str,
    window: TimeWindow,
    workers: usize,
) -> Result<usize> {
    let (cols, body_off) = skip_header_offset(bytes)?;
    let body = &bytes[body_off..];
    if body.is_empty() {
        return Ok(0);
    }

    // With `--end`, keep parse sequential so `ts >= end` can stop the file early
    // (inputs are sorted ascending by exchange ts).
    let workers = if window.end_ms.is_some() {
        1
    } else {
        workers.max(1)
    };
    let buf = if workers == 1 {
        parse_bytes_range(body, cols, window, symbol)?
    } else {
        let est_rows = estimate_rows_from_bytes(body.len());
        let n_chunks = workers.max(1).max((est_rows / SPOT_TRADES_ROWS_PER_GROUP).max(1));
        let ranges = newline_ranges_bytes(body, n_chunks);
        if ranges.is_empty() {
            return Ok(0);
        }
        let symbol_for_parse = Arc::clone(&symbol);
        let parts: Result<Vec<PtPartitionBuffer>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(ranges.len());
            for &(s, e) in &ranges {
                let sym = Arc::clone(&symbol_for_parse);
                handles.push(scope.spawn(move || {
                    parse_bytes_range(&body[s..e], cols, window, sym)
                }));
            }
            let mut out = Vec::with_capacity(handles.len());
            for h in handles {
                out.push(h.join().map_err(|_| anyhow!("parse worker panicked"))??);
            }
            Ok(out)
        });
        merge_ordered_buffers(parts?, symbol)
    };

    partition_and_write(buf, stem)
}

fn extract_streaming(
    path: &Path,
    symbol: Arc<str>,
    stem: &str,
    window: TimeWindow,
) -> Result<usize> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let decoder = MultiGzDecoder::new(BufReader::new(file));
    let schema = spot_trades_schema();
    let mut sinks: HashMap<String, ParquetSink> = HashMap::new();
    let mut buffers: HashMap<String, PtPartitionBuffer> = HashMap::new();
    let mut cols: Option<ColIdx> = None;
    let mut total = 0usize;
    let flush_at = SPOT_TRADES_ROWS_PER_GROUP;

    let result = (|| -> Result<usize> {
        let mut first = true;
        for_each_csv_line(decoder, |line| {
            if first {
                first = false;
                cols = Some(parse_header_cols(line)?);
                return Ok(true);
            }
            let cols = cols.expect("header");
            let mut probe = PtPartitionBuffer::new(Arc::clone(&symbol));
            let cont = match try_parse_trade_line(line, cols, window, &mut probe) {
                Ok(c) => c,
                Err(()) => {
                    let preview = String::from_utf8_lossy(line);
                    bail!("failed to parse trade line: {preview}");
                }
            };
            if !cont {
                return Ok(false);
            }
            if probe.len() == 0 {
                return Ok(true);
            }
            let yyyymm = yyyymm_from_ms(probe.ts_ms[0]);
            let buf = buffers
                .entry(yyyymm.clone())
                .or_insert_with(|| PtPartitionBuffer::new(Arc::clone(&symbol)));
            if buf.ts_ms.capacity() == 0 {
                buf.reserve_rows(flush_at);
            }
            buf.append_buffer(probe);
            if buf.len() >= flush_at {
                let sink = sinks.entry(yyyymm.clone()).or_insert_with(|| {
                    ParquetSink::new_assume_sorted_with_rg(
                        dest_for_partition(symbol.as_ref(), &yyyymm, stem),
                        schema.clone(),
                        SPOT_TRADES_SORT_BY,
                        SPOT_TRADES_ROWS_PER_GROUP,
                    )
                });
                let full =
                    std::mem::replace(buf, PtPartitionBuffer::new(Arc::clone(&symbol)));
                total += sink.write_row_group(full.into_batch()?)?;
            }
            Ok(true)
        })?;

        for (yyyymm, buf) in buffers {
            if buf.len() == 0 {
                continue;
            }
            let sink = sinks.entry(yyyymm.clone()).or_insert_with(|| {
                ParquetSink::new_assume_sorted_with_rg(
                    dest_for_partition(symbol.as_ref(), &yyyymm, stem),
                    schema.clone(),
                    SPOT_TRADES_SORT_BY,
                    SPOT_TRADES_ROWS_PER_GROUP,
                )
            });
            total += sink.write_table(buf.into_batch()?, Some(flush_at))?;
        }
        Ok(total)
    })();

    match result {
        Ok(n) => {
            for (_, sink) in sinks {
                sink.close()?;
            }
            Ok(n)
        }
        Err(e) => {
            for (_, sink) in sinks {
                sink.abort();
            }
            Err(e)
        }
    }
}

fn extract_file(path: &Path, window: TimeWindow, force: bool, workers: usize) -> Result<usize> {
    let symbol_owned = parse_symbol(path)?;
    let stem = source_stem(path);
    let coverage = pt_stem_coverage_ms(&stem);
    // Elide per-row checks when the whole file is inside the CLI window.
    let row_window = window.row_filter_for_coverage(coverage);
    let lake_root = resolve_lake_root();
    let expected = expected_pt_paths(path, &stem, &symbol_owned);
    if force {
        remove_source_outputs(&lake_root, &stem, &expected);
    } else if source_already_extracted(&lake_root, &stem, &expected) {
        return Ok(0);
    }

    let symbol: Arc<str> = Arc::from(symbol_owned);
    let t0 = Instant::now();
    let bytes = match inflate_csv_gz(path) {
        Ok(b) => b,
        Err(_) => {
            return extract_streaming(path, symbol, &stem, row_window);
        }
    };
    let t_inflate = t0.elapsed();

    let t1 = Instant::now();
    let total = extract_from_bytes(&bytes, symbol, &stem, row_window, workers)?;
    let t_parse_write = t1.elapsed();

    if std::env::var_os("EXTRACT_PT_PERF").is_some() {
        eprintln!(
            "PERF inflate={:.3}s parse+write={:.3}s rows={} workers={}",
            t_inflate.as_secs_f64(),
            t_parse_write.as_secs_f64(),
            total,
            workers
        );
    }
    Ok(total)
}

fn progress_style() -> ProgressStyle {
    ProgressStyle::with_template(
        "{spinner:.green} [{bar:30.cyan/blue}] {pos}/{len} {elapsed_precise} {msg}",
    )
    .unwrap()
    .progress_chars("=>-")
}

fn make_progress(len: u64) -> ProgressBar {
    let bar = ProgressBar::new(len);
    bar.set_style(progress_style());
    bar.enable_steady_tick(Duration::from_millis(200));
    bar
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
        cfg.insert("schema", "SPOT_TRADES_SCHEMA".into());
        cfg.insert("parquet_root", PARQUET_ROOT.into());
        cfg.insert("sort_by", format!("{SPOT_TRADES_SORT_BY:?}"));
        cfg.insert(
            "rows_per_group",
            format!("{SPOT_TRADES_ROWS_PER_GROUP} (SPOT_TRADES_ROWS_PER_GROUP)"),
        );
        cfg.insert("lake", lake.display().to_string());
        cfg.insert("workers", workers_planned.to_string());
        cfg.insert("parallel", parallel_mode.into());
        cfg.insert("force", force.to_string());
        cfg.insert("files", jobs.len().to_string());
        cfg.insert("compression", format!("zstd:{ZSTD_LEVEL}"));
        cfg.insert("inflate", "libdeflate".into());
        cfg.insert("engine", "rust+arrow".into());
        print_run_config("extract_pt", &cfg);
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
        let bar = make_progress(1);
        if !quiet {
            bar.set_message(format!("{name}: inflate+parse"));
        }
        let count = extract_file(path, window, force, workers)?;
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
        let bar = make_progress(1);
        if !quiet {
            bar.set_message(format!("{name}: inflate+parse"));
        }
        let count = extract_file(path, window, force, 1)?;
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
                        bar.set_message(name.clone());
                    }
                    let count = extract_file(path, *window, force, 1)?;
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
                            let count = extract_file(path, *window, force, 1)?;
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
    let mut selected = Vec::new();
    let mut names: Vec<_> = std::fs::read_dir(folder)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.ends_with(".csv.gz"))
                .unwrap_or(false)
        })
        .collect();
    names.sort();
    for path in names {
        let symbol = match parse_symbol(&path) {
            Ok(s) => s,
            Err(_) => continue,
        };
        if let Some(set) = symbols {
            if !set.contains(&symbol.to_ascii_uppercase()) {
                continue;
            }
        }
        let stem = source_stem(&path);
        let coverage = pt_stem_coverage_ms(&stem);
        if let Some((lo, hi)) = coverage {
            if !window.overlaps_range(lo, hi) {
                continue;
            }
        }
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

pub fn historical_upload_dir() -> PathBuf {
    let default = "data_storage/raw_history/spot_pt";
    let spec = std::env::var("HISTORICAL_UPLOAD_DIR").unwrap_or_else(|_| default.to_string());
    hive_parquet::resolve_project_path(&spec)
}
