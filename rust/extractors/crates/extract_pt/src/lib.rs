//! Spot public-trades extractor library + optional PyO3 UDF.

#[cfg(feature = "python")]
use mimalloc::MiMalloc;

#[cfg(feature = "python")]
#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

mod engine;

#[cfg(feature = "python")]
mod python;

pub use engine::{
    historical_upload_dir, requested_files_from_folder, run_extract, ExtractStats,
};
pub use hive_parquet::RequestedFile;
