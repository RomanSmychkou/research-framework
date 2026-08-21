"""Tests for the Bybit parser integration launcher."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tests.stage_import import load_stage

_cli = load_stage("download_bybit_history", "scripts/download_bybit_history.py")


class TestBuildCommand(unittest.TestCase):
    def test_builds_flat_public_trade_command(self) -> None:
        command = _cli.build_command(
            parser_root=Path("C:/tools/bybit-parser"),
            source="public-trades",
            symbols=("BTCUSDT",),
            output=Path("C:/data/spot_pt"),
            start="2025-01-01",
            end="2025-01-31",
            concurrency=3,
            timeout=90.0,
        )

        self.assertEqual(
            Path(command[1]),
            Path("C:/tools/bybit-parser/download_public_trades.py"),
        )
        self.assertIn("--flat-output", command)
        self.assertEqual(
            Path(command[command.index("--output") + 1]),
            Path("C:/data/spot_pt"),
        )
        self.assertEqual(command[command.index("--start") + 1], "2025-01-01")
        self.assertEqual(command[command.index("--timeout") + 1], "90.0")


class TestRun(unittest.TestCase):
    def test_runs_each_source_into_ingest_directories(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            parser_root = Path(tmp) / "bybit-parser"
            parser_root.mkdir()
            (parser_root / "download_public_trades.py").touch()
            (parser_root / "download_orderbooks.py").touch()
            output_root = Path(tmp) / "raw_history"
            args = _cli.parse_args(
                [
                    "btcusdt",
                    "--source",
                    "both",
                    "--parser-root",
                    str(parser_root),
                    "--output-root",
                    str(output_root),
                ]
            )

            with patch.object(_cli.subprocess, "run") as run:
                run.return_value.returncode = 0
                self.assertEqual(_cli.run(args), 0)

            self.assertEqual(run.call_count, 2)
            commands = [call.args[0] for call in run.call_args_list]
            self.assertTrue(
                any(
                    "download_public_trades.py" in command[1]
                    and str(output_root / "spot_pt") in command
                    for command in commands
                )
            )
            self.assertTrue(
                any(
                    "download_orderbooks.py" in command[1]
                    and str(output_root / "spot_ob") in command
                    for command in commands
                )
            )


if __name__ == "__main__":
    unittest.main()
