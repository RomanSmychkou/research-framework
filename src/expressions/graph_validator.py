from typing import List

from domain import FilledExpression
from quant_system.unified_hasher import UnifiedHasher


class GraphValidator:
    """Validate dependency presence for a catalog of filled expressions.

    Cycle detection is performed by the topological ordering step in the
    certifier before this validator is called.
    """

    @staticmethod
    def validate_graph(entities: List[FilledExpression]) -> bool:
        """Run all currently enabled graph validations."""

        validation_methods = [
            GraphValidator._all_parents_exist_in_runtime
        ]

        for validation_method in validation_methods:
            validation_result = validation_method(entities)

            if not validation_result:
                raise ValueError(f"Graph validation failed: {validation_method.__name__}")

        return True

    @staticmethod
    def _all_parents_exist_in_runtime(entities: List[FilledExpression]) -> bool:
        """Return whether every parent exists in the current catalog."""
        entities_hashes = [UnifiedHasher.hash_filled_expression(entity) for entity in entities]
        parents_hashes = set()
        for entity in entities:
            parents = entity.expression_context.get("parents", ())
            if not parents:
                continue
            for parent in parents:
                parents_hashes.add(UnifiedHasher.hash_filled_expression(parent))

        return parents_hashes.issubset(entities_hashes)
