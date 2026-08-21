#!/usr/bin/env python3
"""Download Bybit raw history through the sibling ``bybit-parser`` project."""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path
from typing import Sequence

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PARSER_ROOT = PROJECT_ROOT.parent / "bybit-parser"
SOURCE_SPECS = {
    "public-trades": ("download_public_trades.py", "spot_pt"),
    "orderbooks": ("download_orderbooks.py", "spot_ob"),
}


def build_command(
    *,
    parser_root: Path,
    source: str,
    symbols: Sequence[str],
    output: Path,
    start: str | None,
    end: str | None,
    concurrency: int | None,
    timeout: float | None,
) -> list[str]:
    """Build a safe subprocess command for one parser source."""
    script_name, _ = SOURCE_SPECS[source]
    command = [
        sys.executable,
        str(parser_root / script_name),
        *symbols,
        "--output",
        str(output),
        "--flat-output",
    ]
    if start is not None:
        command.extend(["--start", start])
    if end is not None:
        command.extend(["--end", end])
    if concurrency is not None:
        command.extend(["--concurrency", str(concurrency)])
    if timeout is not None:
        command.extend(["--timeout", str(timeout)])
    return command


def resolve_parser_root(value: str | None) -> Path:
    """Resolve the parser from an explicit path, env var, or sibling checkout."""
    configured = value or os.environ.get("BYBIT_PARSER_ROOT")
    return Path(configured).expanduser().resolve() if configured else DEFAULT_PARSER_ROOT


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download Bybit raw files into this project's data layout."
    )
    parser.add_argument("symbols", nargs="+", help="Symbols, for example BTCUSDT SOLUSDT")
    parser.add_argument(
        "--source",
        choices=("public-trades", "orderbooks", "both"),
        default="public-trades",
        help="History source to download (default: public-trades)",
    )
    parser.add_argument(
        "--output-root",
        type=Path,
        default=PROJECT_ROOT / "data_storage" / "raw_history",
        help="Raw-history root (default: data_storage/raw_history)",
    )
    parser.add_argument(
        "--parser-root",
        help="Path to bybit-parser (default: sibling checkout or BYBIT_PARSER_ROOT)",
    )
    parser.add_argument(
        "--start",
        help="First date to download, inclusive (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--end",
        help="Last date to download, inclusive (YYYY-MM-DD)",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        help="Override the parser's default concurrent-download limit",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        help="Override the parser's per-request timeout in seconds",
    )
    args = parser.parse_args(argv)
    if args.concurrency is not None and args.concurrency < 1:
        parser.error("--concurrency must be at least 1")
    if args.timeout is not None and args.timeout <= 0:
        parser.error("--timeout must be greater than 0")
    return args


def run(args: argparse.Namespace) -> int:
    parser_root = resolve_parser_root(args.parser_root)
    if not parser_root.is_dir():
        print(
            f"bybit-parser directory does not exist: {parser_root}\n"
            "Set --parser-root or BYBIT_PARSER_ROOT to its checkout.",
            file=sys.stderr,
        )
        return 2

    sources = tuple(SOURCE_SPECS) if args.source == "both" else (args.source,)
    output_root = args.output_root.expanduser()
    if not output_root.is_absolute():
        output_root = (Path.cwd() / output_root).resolve()

    for source in sources:
        script_name, output_name = SOURCE_SPECS[source]
        script_path = parser_root / script_name
        if not script_path.is_file():
            print(f"parser script does not exist: {script_path}", file=sys.stderr)
            return 2

        output = output_root / output_name
        command = build_command(
            parser_root=parser_root,
            source=source,
            symbols=tuple(symbol.upper() for symbol in args.symbols),
            output=output,
            start=args.start,
            end=args.end,
            concurrency=args.concurrency,
            timeout=args.timeout,
        )
        print(f"Downloading {source} into {output}")
        completed = subprocess.run(command, cwd=parser_root, check=False)
        if completed.returncode != 0:
            return completed.returncode
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    return run(parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
