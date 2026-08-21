from __future__ import annotations

import unittest
from argparse import Namespace
from datetime import datetime
from unittest.mock import patch

from chunks_marker.config import MarkerConfig
from quant_system.unified_hasher import UnifiedHasher
from tests.stage_import import load_stage

_cm = load_stage("chunks_marker_smoke", "02_chunks_marker.py")


class _FakeClient:
    def __init__(self) -> None:
        self.instances_rows: list[tuple[object, ...]] | None = None
        self.executions_rows: list[tuple[object, ...]] | None = None
        self.config_rows: list[tuple[object, ...]] | None = None

    def execute(self, sql: str, params: object = None) -> list[tuple[object, ...]]:
        text = " ".join(sql.split())
        if "FROM system.tables" in text:
            return [
                ("spot_pt",),
                ("chunks_instances",),
                ("process_configs",),
                ("process_executions",),
            ]
        if "count(*) FILTER" in text and "FROM crypto_db.spot_pt" in text:
            if not isinstance(params, dict):
                raise AssertionError("Expected dict params for aggregate count query")
            ranges_n = len([k for k in params.keys() if str(k).startswith("start_")])
            return [tuple(10 for _ in range(ranges_n))]
        if "INSERT INTO crypto_db.chunks_instances" in text:
            assert isinstance(params, list)
            self.instances_rows = params
            return []
        if "INSERT INTO crypto_db.process_configs" in text:
            assert isinstance(params, list)
            self.config_rows = params
            return []
        if "INSERT INTO crypto_db.process_executions" in text:
            assert isinstance(params, list)
            self.executions_rows = params
            return []
        raise AssertionError(f"Unexpected SQL in smoke: {text}")

    def executemany(self, sql: str, params: list[tuple[object, ...]]) -> None:
        text = " ".join(sql.split())
        if "INSERT INTO crypto_db.chunks_instances" in text:
            self.instances_rows = params
            return
        if "INSERT INTO crypto_db.process_configs" in text:
            self.config_rows = params
            return
        if "INSERT INTO crypto_db.process_executions" in text:
            self.executions_rows = params
            return
        raise AssertionError(f"Unexpected bulk SQL in smoke: {text}")


def _marker_config(args: Namespace, client: object) -> MarkerConfig:
    return MarkerConfig(
        client=client,
        data_client=client,
        database="crypto_db",
        symbol=str(args.symbol),
        start=datetime(2024, 1, 1, 0, 0, 0),
        end=datetime(2024, 1, 1, 0, 1, 0),
        tables_to_mark=tuple(str(args.tables_to_mark).split(",")),
        submit_ranges=bool(args.submit_ranges),
        n_chunks_united=int(args.n_chunks_united),
        debug=bool(args.debug),
        manual_mode=bool(args.manual_mode),
        manual_chunk_description=str(args.manual_chunk_description),
        show_manuals_history=int(args.show_manuals_history),
    )


class TestChunksMarkerSmoke(unittest.TestCase):
    def test_main_smoke_inserts_instances_and_session_result(self) -> None:
        fake = _FakeClient()
        args = Namespace(
            symbol="BTCUSDT",
            start_date="2024-01-01T00:00:00Z",
            end_date="2024-01-01T00:01:00Z",
            tables_to_mark="spot_pt",
            submit_ranges=True,
            n_chunks_united=2,
            host="127.0.0.1",
            port=9000,
            user="default",
            password="",
            database="crypto_db",
            debug=False,
            manual_mode=False,
            manual_chunk_description="",
            show_manuals_history=0,
        )
        config = _marker_config(args, fake)

        with (
            patch.object(_cm, "parse_args", return_value=args),
            patch.object(_cm, "build_marker_config", return_value=config),
            patch.object(_cm.quant_env, "current_git_hash", return_value="g123"),
        ):
            _cm.main()

        assert fake.instances_rows is not None
        assert fake.executions_rows is not None
        assert fake.config_rows is not None

        self.assertEqual(len(fake.instances_rows), 6)  # 2 global chunks * 3 local TVT
        self.assertEqual(len(fake.executions_rows), 1)
        self.assertEqual(len(fake.config_rows), 1)

        for row in fake.instances_rows:
            self.assertEqual(row[0], "BTCUSDT")
            self.assertIn("source_table=spot_pt", str(row[2]))
            self.assertEqual(row[3], "united")
            self.assertIn(row[4], ("train", "validation", "test"))
            self.assertEqual(row[9], "g123")

        session = fake.executions_rows[0]
        self.assertEqual(session[1], "BTCUSDT")
        self.assertEqual(session[2], "chunk_marking")
        self.assertEqual(session[6], "g123")
        instance_hashes = [row[7] for row in fake.instances_rows]
        self.assertEqual(session[5], UnifiedHasher.hash_execution_result(tuple(instance_hashes)))

    def test_main_keeps_empty_global_chunk(self) -> None:
        class _BoundaryGapClient:
            def __init__(self) -> None:
                self.instances_rows: list[tuple[object, ...]] | None = None
                self.executions_rows: list[tuple[object, ...]] | None = None

            def execute(self, sql: str, params: object = None) -> list[tuple[object, ...]]:
                text = " ".join(sql.split())
                if "FROM system.tables" in text:
                    return [
                        ("spot_pt",),
                        ("chunks_instances",),
                        ("process_configs",),
                        ("process_executions",),
                    ]
                if "count(*) FILTER" in text and "FROM crypto_db.spot_pt" in text:
                    if not isinstance(params, dict):
                        raise AssertionError("Expected dict params for aggregate count query")
                    ranges_n = len([k for k in params.keys() if str(k).startswith("start_")])
                    return [tuple(0 for _ in range(ranges_n))]
                if "INSERT INTO crypto_db.chunks_instances" in text:
                    assert isinstance(params, list)
                    self.instances_rows = params
                    return []
                if "INSERT INTO crypto_db.process_configs" in text:
                    assert isinstance(params, list)
                    return []
                if "INSERT INTO crypto_db.process_executions" in text:
                    assert isinstance(params, list)
                    self.executions_rows = params
                    return []
                raise AssertionError(f"Unexpected SQL in smoke: {text}")

            def executemany(self, sql: str, params: list[tuple[object, ...]]) -> None:
                text = " ".join(sql.split())
                if "INSERT INTO crypto_db.chunks_instances" in text:
                    self.instances_rows = params
                    return
                if "INSERT INTO crypto_db.process_configs" in text:
                    return
                if "INSERT INTO crypto_db.process_executions" in text:
                    self.executions_rows = params
                    return
                raise AssertionError(f"Unexpected bulk SQL in smoke: {text}")

        fake = _BoundaryGapClient()
        args = Namespace(
            symbol="BTCUSDT",
            start_date="2024-01-01T00:00:00Z",
            end_date="2024-01-01T00:01:00Z",
            tables_to_mark="spot_pt",
            submit_ranges=True,
            n_chunks_united=3,
            host="127.0.0.1",
            port=9000,
            user="default",
            password="",
            database="crypto_db",
            debug=False,
            manual_mode=False,
            manual_chunk_description="",
            show_manuals_history=0,
        )
        config = _marker_config(args, fake)

        with (
            patch.object(_cm, "parse_args", return_value=args),
            patch.object(_cm, "build_marker_config", return_value=config),
            patch.object(_cm.quant_env, "current_git_hash", return_value="g123"),
        ):
            _cm.main()

        assert fake.instances_rows is not None
        assert fake.executions_rows is not None
        self.assertEqual(len(fake.instances_rows), 9)
        instance_hashes = [row[7] for row in fake.instances_rows]
        self.assertEqual(
            fake.executions_rows[0][5],
            UnifiedHasher.hash_execution_result(tuple(instance_hashes)),
        )

    def test_manual_mode_inserts_single_chunk_per_table(self) -> None:
        class _ManualClient:
            def __init__(self) -> None:
                self.manual_rows: list[tuple[object, ...]] | None = None

            def execute(self, sql: str, params: object = None) -> list[tuple[object, ...]]:
                text = " ".join(sql.split())
                if "FROM system.tables" in text:
                    return [
                        ("spot_pt",),
                        ("spot_trades",),
                        ("chunks_instances",),
                        ("process_configs",),
                        ("process_executions",),
                    ]
                if "INSERT INTO crypto_db.chunks_instances" in text:
                    assert isinstance(params, list)
                    self.manual_rows = params
                    return []
                if (
                    "FROM crypto_db.chunks_instances" in text
                    and "AND chunk_type = 'manual'" in text
                    and "ORDER BY created_at DESC" in text
                ):
                    return []
                raise AssertionError(f"Unexpected SQL in manual smoke: {text}")

            def executemany(self, sql: str, params: list[tuple[object, ...]]) -> None:
                text = " ".join(sql.split())
                if "INSERT INTO crypto_db.chunks_instances" in text:
                    self.manual_rows = params
                    return
                raise AssertionError(f"Unexpected bulk SQL in manual smoke: {text}")

        fake = _ManualClient()
        args = Namespace(
            symbol="BTCUSDT",
            start_date="2024-01-01T00:00:00Z",
            end_date="2024-01-01T00:01:00Z",
            tables_to_mark="spot_pt,spot_trades",
            submit_ranges=False,
            n_chunks_united=30,
            host="127.0.0.1",
            port=9000,
            user="default",
            password="",
            database="crypto_db",
            debug=False,
            manual_mode=True,
            manual_chunk_description="ops manual chunk",
            show_manuals_history=0,
        )
        config = _marker_config(args, fake)

        with (
            patch.object(_cm, "parse_args", return_value=args),
            patch.object(_cm, "build_marker_config", return_value=config),
            patch.object(_cm.quant_env, "current_git_hash", return_value="g123"),
        ):
            _cm.main()

        assert fake.manual_rows is not None
        self.assertEqual(len(fake.manual_rows), 2)
        tables = [str(row[2]).split("source_table=", 1)[1] for row in fake.manual_rows]
        self.assertEqual(sorted(tables), ["spot_pt", "spot_trades"])
        for row in fake.manual_rows:
            self.assertEqual(row[0], "BTCUSDT")
            self.assertIn("ops manual chunk", str(row[2]))
            self.assertEqual(row[3], "manual")
            self.assertEqual(row[4], "train")
            expected_hash = UnifiedHasher.hash_chunk(
                symbol="BTCUSDT",
                chunk_type="manual",
                chunk_subtype="train",
                chunk_start=datetime(2024, 1, 1, 0, 0, 0),
                chunk_end=datetime(2024, 1, 1, 0, 1, 0),
            )
            self.assertEqual(row[7], expected_hash)


if __name__ == "__main__":
    unittest.main()
