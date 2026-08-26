//! Append sorted Arrow batches as native Parquet row groups into one file.

use anyhow::{bail, Context, Result};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::column::writer::ColumnCloseResult;
use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::types::ColumnPath;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crate::arrow_util::prepare_table;
use crate::scheme::ZSTD_LEVEL;

static STAGING_SEQ: AtomicU64 = AtomicU64::new(0);

/// Unique parquet path in the process temp dir (short, not on the hive bind-mount).
pub fn unique_staging_path(label: &str) -> PathBuf {
    let n = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let safe: String = label
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(80)
        .collect();
    std::env::temp_dir().join(format!(
        "rf-{}-{}-{n}.parquet",
        std::process::id(),
        safe
    ))
}

/// Stage parquet bytes in the container temp dir, not next to `dest`.
///
/// Hive output paths with 64-char hashes exceed Windows MAX_PATH once bind-mounted
/// from Docker Desktop. `rename()` of `file.parquet.tmp` on that mount returns ENOENT.
pub(crate) fn staging_tmp_path(dest: &Path) -> PathBuf {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let n = STAGING_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut hasher = DefaultHasher::new();
    dest.hash(&mut hasher);
    std::env::temp_dir().join(format!(
        "rf-{}-{n}-{:016x}.tmp",
        std::process::id(),
        hasher.finish()
    ))
}

/// Replace `dest` with `tmp` by copy. Do not rename across filesystems.
///
/// Staging lives in the container temp dir; hive output is a Docker bind-mount.
/// `rename()` onto that mount is EXDEV, and some 9p implementations delete the
/// source file when the cross-device rename fails.
pub(crate) fn publish_tmp_file(tmp: &Path, dest: &Path) -> Result<()> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    if let Ok(f) = File::open(tmp) {
        let _ = f.sync_all();
    }
    if dest.exists() {
        fs::remove_file(dest)
            .with_context(|| format!("remove existing {}", dest.display()))?;
    }
    fs::copy(tmp, dest).map_err(|err| {
        anyhow::anyhow!(
            "copy {} -> {}: {err} (tmp exists={}, dest_parent exists={})",
            tmp.display(),
            dest.display(),
            tmp.exists(),
            dest.parent().map(|p| p.exists()).unwrap_or(false)
        )
    })?;
    fs::remove_file(tmp).with_context(|| format!("remove tmp {}", tmp.display()))?;
    Ok(())
}

/// Concatenate existing shard parquet files into `dest`, then delete the shards.
pub fn finalize_parquet_shards(shards: &[PathBuf], dest: &Path) -> Result<usize> {
    let mut existing: Vec<PathBuf> = shards
        .iter()
        .filter(|p| p.is_file())
        .cloned()
        .collect();
    existing.sort();
    if existing.is_empty() {
        return Ok(0);
    }
    let n = concat_parquet_files(&existing, dest)?;
    for p in &existing {
        let _ = fs::remove_file(p);
    }
    Ok(n)
}

fn writer_props(max_row_group_rows: Option<usize>) -> Result<WriterProperties> {
    let zstd = ZstdLevel::try_new(ZSTD_LEVEL).context("invalid zstd level")?;
    // Dict encoding helps low-cardinality string cols; skip for f64 / nested lists.
    // Chunk stats (not Page): nested OB floats make page stats dominate write CPU.
    let mut b = WriterProperties::builder()
        .set_compression(Compression::ZSTD(zstd))
        .set_dictionary_enabled(false)
        .set_column_dictionary_enabled(ColumnPath::from("topic"), true)
        .set_column_dictionary_enabled(ColumnPath::from("update_type"), true)
        .set_column_dictionary_enabled(ColumnPath::from("symbol"), true)
        .set_column_dictionary_enabled(ColumnPath::from("side"), true)
        // None: page/chunk stats on nested f64 lists dominate OB encode CPU; values unchanged.
        .set_statistics_enabled(EnabledStatistics::None)
        .set_data_page_size_limit(4 * 1024 * 1024);
    if let Some(n) = max_row_group_rows {
        b = b.set_max_row_group_row_count(Some(n));
    }
    Ok(b.build())
}

/// Append sorted Arrow batches as native Parquet row groups into one file.
pub struct ParquetSink {
    path: PathBuf,
    tmp: PathBuf,
    schema: Arc<Schema>,
    sort_by: Vec<String>,
    assume_sorted: bool,
    max_row_group_rows: Option<usize>,
    writer: Option<ArrowWriter<File>>,
    pub rows: usize,
    pub row_groups: usize,
}

impl ParquetSink {
    pub fn new(path: PathBuf, schema: Schema, sort_by: &[&str]) -> Self {
        Self::with_options(path, schema, sort_by, false, None)
    }

    /// Like [`new`](Self::new), but skips sort-check/`take` when caller guarantees order.
    pub fn new_assume_sorted(path: PathBuf, schema: Schema, sort_by: &[&str]) -> Self {
        Self::with_options(path, schema, sort_by, true, None)
    }

    /// Assume sorted + force native row-group boundaries at `rows_per_group`.
    pub fn new_assume_sorted_with_rg(
        path: PathBuf,
        schema: Schema,
        sort_by: &[&str],
        rows_per_group: usize,
    ) -> Self {
        Self::with_options(path, schema, sort_by, true, Some(rows_per_group))
    }

    fn with_options(
        path: PathBuf,
        schema: Schema,
        sort_by: &[&str],
        assume_sorted: bool,
        max_row_group_rows: Option<usize>,
    ) -> Self {
        // Stage off the hive bind-mount; see staging_tmp_path.
        let tmp = staging_tmp_path(&path);
        Self {
            path,
            tmp,
            schema: Arc::new(schema),
            sort_by: sort_by.iter().map(|s| (*s).to_string()).collect(),
            assume_sorted,
            max_row_group_rows,
            writer: None,
            rows: 0,
            row_groups: 0,
        }
    }

    fn ensure_writer(&mut self) -> Result<&mut ArrowWriter<File>> {
        if self.writer.is_none() {
            if let Some(parent) = self.path.parent() {
                fs::create_dir_all(parent)?;
            }
            let file = File::create(&self.tmp)
                .with_context(|| format!("create tmp {}", self.tmp.display()))?;
            let props = writer_props(self.max_row_group_rows)?;
            let writer = ArrowWriter::try_new(file, self.schema.clone(), Some(props))?;
            self.writer = Some(writer);
        }
        Ok(self.writer.as_mut().unwrap())
    }

    fn prepare(&self, batch: RecordBatch) -> Result<RecordBatch> {
        if self.assume_sorted {
            // Fast path: schema alignment only (no O(n) sortedness scan / take).
            if batch.schema().as_ref() == self.schema.as_ref() {
                return Ok(batch);
            }
            return prepare_table(batch, self.schema.as_ref(), &[]);
        }
        let sort_refs: Vec<&str> = self.sort_by.iter().map(|s| s.as_str()).collect();
        prepare_table(batch, self.schema.as_ref(), &sort_refs)
    }

    pub fn write_row_group(&mut self, batch: RecordBatch) -> Result<usize> {
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        let prepared = self.prepare(batch)?;
        let n = prepared.num_rows();
        let writer = self.ensure_writer()?;
        writer.write(&prepared)?;
        // Force a native row-group boundary (scheme rows_per_group).
        writer.flush()?;
        self.rows += n;
        self.row_groups += 1;
        Ok(n)
    }

    /// Write `batch`, optionally splitting into native row groups of `rows_per_group`.
    pub fn write_table(
        &mut self,
        batch: RecordBatch,
        rows_per_group: Option<usize>,
    ) -> Result<usize> {
        if batch.num_rows() == 0 {
            return Ok(0);
        }
        let prepared = self.prepare(batch)?;
        let n = prepared.num_rows();
        let mut groups_added = 0usize;
        {
            let writer = self.ensure_writer()?;
            match rows_per_group {
                None | Some(0) => {
                    writer.write(&prepared)?;
                    groups_added = 1;
                }
                Some(rpg) if n <= rpg => {
                    writer.write(&prepared)?;
                    groups_added = 1;
                }
                Some(rpg) => {
                    let mut offset = 0;
                    while offset < n {
                        let end = (offset + rpg).min(n);
                        let slice = prepared.slice(offset, end - offset);
                        writer.write(&slice)?;
                        writer.flush()?;
                        groups_added += 1;
                        offset = end;
                    }
                }
            }
        }
        self.rows += n;
        self.row_groups += groups_added;
        Ok(n)
    }

    pub fn close(mut self) -> Result<Option<PathBuf>> {
        let Some(writer) = self.writer.take() else {
            return Ok(None);
        };
        writer.close()?;
        publish_tmp_file(&self.tmp, &self.path)?;
        Ok(Some(self.path))
    }

    pub fn abort(mut self) {
        if let Some(writer) = self.writer.take() {
            let _ = writer.close();
        }
        let _ = fs::remove_file(&self.tmp);
    }
}

/// Write a single RecordBatch as one Parquet file (one row group). Used for parallel RG encode.
pub fn write_single_row_group_file(
    path: &Path,
    schema: Arc<Schema>,
    batch: RecordBatch,
) -> Result<usize> {
    if batch.num_rows() == 0 {
        return Ok(0);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let n = batch.num_rows();
    let props = writer_props(Some(n.max(1)))?;
    let file = File::create(path).with_context(|| format!("create {}", path.display()))?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(n)
}

/// Concatenate parquet files by copying column-chunk bytes (no re-encode).
/// Port of arrow-rs `parquet-concat` for in-process use.
pub fn concat_parquet_files(shard_paths: &[PathBuf], dest: &Path) -> Result<usize> {
    if shard_paths.is_empty() {
        bail!("concat_parquet_files: no inputs");
    }
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = staging_tmp_path(dest);
    let output = File::create(&tmp).with_context(|| format!("create {}", tmp.display()))?;

    let inputs = shard_paths
        .iter()
        .map(|p| {
            let reader = File::open(p).with_context(|| format!("open shard {}", p.display()))?;
            let metadata = ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Optional)
                .parse_and_finish(&reader)?;
            Ok::<_, anyhow::Error>((reader, metadata))
        })
        .collect::<Result<Vec<_>>>()?;

    let expected = inputs[0].1.file_metadata().schema();
    for (_, metadata) in inputs.iter().skip(1) {
        let actual = metadata.file_metadata().schema();
        if expected != actual {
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
                let result = ColumnCloseResult {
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
    publish_tmp_file(&tmp, dest)?;
    Ok(total_rows as usize)
}

/// Concatenate shard files into one destination, preserving row groups.
/// Prefer ordered in-memory writers; this re-encodes and is a fallback only.
pub fn merge_parquet_shards(
    shard_paths: &[PathBuf],
    dest: &Path,
    schema: &Schema,
) -> Result<usize> {
    if shard_paths.is_empty() {
        return Ok(0);
    }
    // Fast path: byte-level concat (no re-encode).
    match concat_parquet_files(shard_paths, dest) {
        Ok(n) => return Ok(n),
        Err(_) => { /* fall through to re-encode */ }
    }
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = staging_tmp_path(dest);
    let file = File::create(&tmp)?;
    let props = writer_props(None)?;
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema.clone()), Some(props))?;
    let mut rows = 0usize;
    let result = (|| -> Result<usize> {
        for shard in shard_paths {
            let file = File::open(shard)
                .with_context(|| format!("open shard {}", shard.display()))?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            let reader = builder.build()?;
            for batch in reader {
                let batch = batch?;
                let n = batch.num_rows();
                writer.write(&batch)?;
                writer.flush()?;
                rows += n;
            }
        }
        writer.close()?;
        publish_tmp_file(&tmp, dest)?;
        Ok(rows)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Inflate a whole `.gz` file with libdeflate (single gzip member; ISIZE-sized output).
///
/// Falls through with an error for multi-member gzip, corrupt input, or size > `max_uncompressed`
/// so callers can fall back to streaming `MultiGzDecoder`.
pub fn inflate_gzip_file_libdeflate(path: &Path, max_uncompressed: u64) -> Result<Vec<u8>> {
    let compressed =
        fs::read(path).with_context(|| format!("read gzip {}", path.display()))?;
    if compressed.len() < 18 || compressed[0] != 0x1f || compressed[1] != 0x8b {
        bail!("not a gzip file: {}", path.display());
    }
    // Last 4 bytes: ISIZE (uncompressed size mod 2^32). Fine for single-member files < 4 GiB.
    let isize = u32::from_le_bytes(
        compressed[compressed.len() - 4..]
            .try_into()
            .expect("gzip footer"),
    ) as u64;
    if isize == 0 {
        bail!("gzip ISIZE is 0");
    }
    if isize > max_uncompressed {
        bail!("gzip too large ({isize} bytes)");
    }
    let mut out = vec![0u8; isize as usize];
    let mut dec = libdeflater::Decompressor::new();
    let n = dec
        .gzip_decompress(&compressed, &mut out)
        .map_err(|e| anyhow::anyhow!("libdeflate gzip failed: {e:?}"))?;
    out.truncate(n);
    Ok(out)
}

/// Read a ZIP member's raw deflate payload and inflate with libdeflate (often ~2× zlib-ng).
pub fn inflate_zip_member_libdeflate(path: &Path, max_uncompressed: u64) -> Result<Vec<u8>> {
    use std::io::{Seek, SeekFrom};
    use zip::ZipArchive;

    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut archive = ZipArchive::new(file)?;
    let members: Vec<_> = (0..archive.len())
        .filter(|&i| archive.by_index(i).map(|m| !m.is_dir()).unwrap_or(false))
        .collect();
    if members.len() != 1 {
        bail!(
            "Expected exactly one file in {:?}, found {}",
            path.file_name(),
            members.len()
        );
    }
    let member = archive.by_index(members[0])?;
    let uncomp = member.size();
    let comp = member.compressed_size() as usize;
    let data_start = member.data_start();
    if uncomp > max_uncompressed {
        bail!("ZIP member too large ({uncomp} bytes)");
    }
    // Only raw deflate (method 8) is handled here; other methods fall back to zip crate.
    if member.compression() != zip::CompressionMethod::Deflated {
        drop(member);
        drop(archive);
        let file = File::open(path)?;
        let mut archive = ZipArchive::new(file)?;
        let mut member = archive.by_index(members[0])?;
        let mut out = Vec::with_capacity(uncomp as usize);
        std::io::copy(&mut member, &mut out)?;
        return Ok(out);
    }
    drop(member);
    drop(archive);

    let mut f = File::open(path)?;
    f.seek(SeekFrom::Start(data_start))?;
    let mut compressed = vec![0u8; comp];
    f.read_exact(&mut compressed)?;

    let mut out = vec![0u8; uncomp as usize];
    let mut dec = libdeflater::Decompressor::new();
    let n = dec
        .deflate_decompress(&compressed, &mut out)
        .map_err(|e| anyhow::anyhow!("libdeflate decompress failed: {e:?}"))?;
    if n != uncomp as usize {
        bail!("libdeflate size mismatch: got {n}, expected {uncomp}");
    }
    Ok(out)
}

/// Convenience: write bytes to path (for tests / callers that build in-memory parquet).
#[allow(dead_code)]
pub fn write_bytes(path: &Path, bytes: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = File::create(path)?;
    f.write_all(bytes)?;
    Ok(())
}
