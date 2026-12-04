from __future__ import annotations

import hashlib
import types
import unittest

from domain import SQLExpression, UnfilledExpression
from quant_system.unified_hasher import UnifiedHasher


def _feature(**_: object) -> int:
    return 1


class StableExpressionHashTest(unittest.TestCase):
    def test_hash_does_not_depend_on_function_address(self) -> None:
        # Same function loaded in another process lives at another address.
        copy = types.FunctionType(_feature.__code__, _feature.__globals__, _feature.__name__)
        copy.__qualname__ = _feature.__qualname__
        self.assertNotEqual(id(copy), id(_feature))
        self.assertEqual(
            UnifiedHasher.hash_unfilled_expression(UnfilledExpression(unfilled_function=_feature)),
            UnifiedHasher.hash_unfilled_expression(UnfilledExpression(unfilled_function=copy)),
        )

    def test_sql_template_hash_is_unchanged(self) -> None:
        sql = SQLExpression("SELECT {price_column} FROM t")
        joined = f"unfilled_function={sql!r}|required_params="
        self.assertEqual(
            UnifiedHasher.hash_unfilled_expression(UnfilledExpression(unfilled_function=sql)),
            hashlib.sha256(joined.encode()).hexdigest(),
        )


if __name__ == "__main__":
    unittest.main()
