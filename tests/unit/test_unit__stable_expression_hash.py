from __future__ import annotations

import hashlib
import os
import subprocess
import sys
import unittest
from pathlib import Path

from domain import SQLExpression, UnfilledExpression
from quant_system.unified_hasher import UnifiedHasher

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = """
from active_declarations import certified_expressions
from quant_system.unified_hasher import UnifiedHasher
print(sorted(
    UnifiedHasher.hash_filled_expression(item.entity)
    for by_role in certified_expressions.values()
    for items in by_role.values()
    for item in items
))
"""


class StableExpressionHashTest(unittest.TestCase):
    def test_certified_hashes_match_across_processes(self) -> None:
        env = {**os.environ, "PYTHONPATH": f"{ROOT / 'src'}:{ROOT}"}
        runs = [
            subprocess.run(
                [sys.executable, "-c", SCRIPT], cwd=ROOT, env=env,
                check=True, capture_output=True, text=True,
            ).stdout
            for _ in range(2)
        ]
        self.assertNotEqual(runs[0].strip(), "[]")
        self.assertEqual(runs[0], runs[1])

    def test_sql_template_hash_is_unchanged(self) -> None:
        sql = SQLExpression("SELECT {price_column} FROM t")
        joined = f"unfilled_function={sql!r}|required_params="
        self.assertEqual(
            UnifiedHasher.hash_unfilled_expression(UnfilledExpression(unfilled_function=sql)),
            hashlib.sha256(joined.encode()).hexdigest(),
        )


if __name__ == "__main__":
    unittest.main()
