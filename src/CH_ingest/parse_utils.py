from pathlib import Path

from CH_ingest.config import (
    FILENAME_RE_DAY,
    FILENAME_RE_MONTH,
    ORDERBOOK_FILENAME_RE,
    RAW_ORDERBOOK_DIR,
)

__all__ = [
    "RAW_ORDERBOOK_DIR",
    "get_orderbook_filenames",
    "parse_orderbook_filename",
    "parse_symbol",
]


def parse_symbol(path: Path) -> str:
    name = path.name
    m = FILENAME_RE_MONTH.match(name)
    if m:
        return m.group(1)
    m = FILENAME_RE_DAY.match(name)
    if m:
        return m.group(1)
    raise ValueError(
        "File name must match SYMBOL-YYYY-MM.csv.gz or " f"SYMBOL_YYYY-MM-DD.csv.gz, got: {name!r}"
    )


def parse_orderbook_filename(name: str) -> tuple[int, int, int, str, int]:
    """Parse ``YYYY-MM-DD_SYMBOL_obN.data.zip`` → (year, month, day, symbol, levels)."""
    matched = ORDERBOOK_FILENAME_RE.fullmatch(Path(name).name)
    if matched is None:
        raise ValueError(
            "File name must match YYYY-MM-DD_SYMBOL_obN.data.zip, "
            f"got: {Path(name).name!r}"
        )
    return (
        int(matched["y"]),
        int(matched["m"]),
        int(matched["d"]),
        matched["symbol"],
        int(matched["levels"]),
    )


def get_orderbook_filenames(folder: Path) -> list[str]:
    if not folder.is_dir():
        return []
    return sorted(
        path.name
        for path in folder.iterdir()
        if path.is_file() and ORDERBOOK_FILENAME_RE.fullmatch(path.name)
    )

def _parse_side(raw: bytes) -> str:
    if not raw:
        return "buy"
    lead = raw[0] | 0x20
    if lead == ord("b"):
        return "buy"
    if lead == ord("s"):
        return "sell"
    text = raw.decode("utf-8", "replace").strip().lower()
    if text in ("buy", "b"):
        return "buy"
    if text in ("sell", "s"):
        return "sell"
    # spot_trades.side is Enum8('buy'=1, 'sell'=2) in ClickHouse,
    # if unknown then raise an error
    raise ValueError(f"Invalid side: {raw!r}")


def _parse_ts_ms(raw: bytes) -> int:
    try:
        return int(raw)
    except ValueError:
        return int(float(raw))
