"""Certify filled expressions before they enter the computation pipeline.

Certification validates the dependency graph, orders expressions
topologically, and registers the resulting catalog entries in the ledger.
"""

from typing import List

from domain import FilledExpression, Materialized
from quant_system.unified_hasher import UnifiedHasher
from src.expressions.graph_validator import GraphValidator
from src.expressions.ledger import EntityLedger


class FilledExpressionCertifier:

    def __init__(self,
        ledger: EntityLedger,
        expressions_catalog: List[FilledExpression],
    ) -> None:
        self._ledger: EntityLedger = ledger
        self._expressions_catalog: List[FilledExpression] = expressions_catalog
        self._certified_cache: List[Materialized[FilledExpression]] | None = None

    def certified(self) -> List[Materialized[FilledExpression]]:
        """Validate, order, and register the expressions in the catalog."""
        if self._certified_cache is not None:
            return self._certified_cache

        certifier_session_hash = UnifiedHasher.hash_certifier_session()
        certified_expressions = []

        toposorted_expressions = self.get_toposorted_expressions()
        GraphValidator.validate_graph(toposorted_expressions)

        for expression in toposorted_expressions:
            self._ledger.register(expression)
            certified_expressions.append(Materialized(expression, certifier_session_hash))

        self._certified_cache = certified_expressions
        return certified_expressions

    def get_toposorted_expressions(self) -> List[FilledExpression]:
        expressions = self._expressions_catalog
        if not expressions:
            return []

        by_hash = {
            UnifiedHasher.hash_filled_expression(expression): expression
            for expression in expressions
        }

        children: dict[str, list[str]] = {
            expression_hash: [] for expression_hash in by_hash
        }
        in_degree: dict[str, int] = {
            expression_hash: 0 for expression_hash in by_hash
        }

        for expression_hash, expression in by_hash.items():
            parents = expression.expression_context.get("parents", ())
            for parent in parents:
                parent_hash = UnifiedHasher.hash_filled_expression(parent)
                if parent_hash not in by_hash:
                    continue
                children[parent_hash].append(expression_hash)
                in_degree[expression_hash] += 1

        ready = sorted(
            expression_hash
            for expression_hash, degree in in_degree.items()
            if degree == 0
        )
        ordered: List[FilledExpression] = []

        while ready:
            ready.sort()
            current_hash = ready.pop(0)
            ordered.append(by_hash[current_hash])

            for child_hash in children[current_hash]:
                in_degree[child_hash] -= 1
                if in_degree[child_hash] == 0:
                    ready.append(child_hash)

        if len(ordered) != len(by_hash):
            raise ValueError("Expression dependency graph contains a cycle")

        return ordered
