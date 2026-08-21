//! CLI entry for extract-ob (builds [`RequestedFile`] then calls [`extract_ob::run_extract`]).

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use anyhow::{bail, Result};
use clap::Parser;
use extract_ob::{raw_orderbook_dir, requested_files_from_folder, run_extract};
use hive_parquet::{default_ob_extract_workers, load_dotenv, TimeWindow};
use std::collections::HashSet;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(
    name = "extract-ob",
    about = "Extract spot order-book *.data.zip into Hive Parquet (Rust)."
)]
struct Args {
    /// Directory with YYYY-MM-DD_SYMBOL_obN.data.zip
    folder: Option<PathBuf>,
    #[arg(long, num_args = 1..)]
    symbols: Option<Vec<String>>,
    #[arg(long)]
    max_files: Option<usize>,
    /// Inclusive UTC lower bound (file select + per-row slice).
    #[arg(long)]
    start: Option<String>,
    /// Exclusive UTC upper bound (file select + per-row slice).
    #[arg(long)]
    end: Option<String>,
    #[arg(long, default_value_t = default_ob_extract_workers())]
    workers: usize,
    #[arg(long)]
    force: bool,
    #[arg(long)]
    result_hash: String,
    #[arg(long)]
    chunk_subtype: String,
    #[arg(long)]
    chunk_hash: String,
}

fn main() -> Result<()> {
    load_dotenv();
    let args = Args::parse();
    if args.workers < 1 {
        bail!("--workers must be >= 1");
    }

    let folder = match args.folder {
        Some(p) => {
            let p = if p.is_absolute() {
                p
            } else {
                std::env::current_dir()?.join(p)
            };
            p.canonicalize().unwrap_or(p)
        }
        None => raw_orderbook_dir(),
    };
    if !folder.is_dir() {
        bail!("Not a directory: {}", folder.display());
    }

    let window = TimeWindow::parse(args.start.as_deref(), args.end.as_deref())?;
    let symbols: Option<HashSet<String>> = args
        .symbols
        .map(|v| v.into_iter().map(|s| s.to_ascii_uppercase()).collect());

    let files = requested_files_from_folder(
        &folder,
        window,
        symbols.as_ref(),
        args.max_files,
    )?;
    if files.is_empty() {
        eprintln!("No matching order-book ZIPs in {}", folder.display());
        return Ok(());
    }

    let files = files
        .into_iter()
        .map(|mut file| {
            file.result_hash = Some(args.result_hash.clone());
            file.chunk_subtype = Some(args.chunk_subtype.clone());
            file.chunk_hash = Some(args.chunk_hash.clone());
            file
        })
        .collect::<Vec<_>>();
    let _stats = run_extract(&files, args.workers, args.force, false)?;
    Ok(())
}
