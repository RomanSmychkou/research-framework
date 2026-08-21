from __future__ import annotations

from typing import Union

from domain import FilledExpression, UnfilledExpression
from quant_system import quant_env
from quant_system.quant_env import current_git_hash
from quant_system.unified_hasher import UnifiedHasher
from storages.postgresql.io import postgres_insert_rows


class EntityLedger:
    def __init__(self, pg_client: object) -> None:
        self._pg_client = pg_client
        self._schema = quant_env.POSTGRES_SCHEMA

    def _check_template_exists(self, expression_hash: str) -> bool:
        sql = f"""
SELECT count(*)
FROM {self._schema}.unfilled_expressions
WHERE unfilled_expression_hash = %(unfilled_expression_hash)s
"""
        return int(
            self._pg_client.execute(
                sql,
                {"unfilled_expression_hash": expression_hash},
            )[0][0]
        ) > 0

    def _check_filled_expression_exists(self, filled_expression_hash: str) -> bool:
        sql = f"""
SELECT count(*)
FROM {self._schema}.filled_expressions
WHERE filled_expression_hash = %(filled_expression_hash)s
"""
        return int(
            self._pg_client.execute(
                sql, {"filled_expression_hash": filled_expression_hash}
            )[0][0]
        ) > 0

    @staticmethod
    def _parent_hashes(entity: FilledExpression) -> list[str]:
        parents = entity.expression_context.get("parents", ())
        return sorted(UnifiedHasher.hash_filled_expression(parent) for parent in parents)

    def _append_template(self, template: UnfilledExpression) -> None:
        expression_hash = UnifiedHasher.hash_unfilled_expression(template)
        git_hash = current_git_hash()
        postgres_insert_rows(
            self._pg_client,
            database=self._schema,
            table="unfilled_expressions",
            columns=(
                "expression_function",
                "required_context_keys",
                "unfilled_expression_hash",
                "git_hash",
            ),
            rows=[
                (
                    repr(template.unfilled_function),
                    sorted(".".join(path) for path in template.required_params),
                    expression_hash,
                    git_hash,
                )
            ],
        )

    def _append_filled_expression(self, entity: FilledExpression) -> None:
        unfilled_expression_hash = UnifiedHasher.hash_unfilled_expression(entity.unfilled_expression)
        filled_expression_hash = UnifiedHasher.hash_filled_expression(entity)
        git_hash = current_git_hash()
        postgres_insert_rows(
            self._pg_client,
            database=self._schema,
            table="filled_expressions",
            columns=(
                "unfilled_expression_hash",
                "parent_hashes",
                "role",
                "expression_context",
                "filled_expression_hash",
                "git_hash",
            ),
            rows=[
                (
                    unfilled_expression_hash,
                    self._parent_hashes(entity),
                    entity.role.value,
                    UnifiedHasher._serialize_context(entity.expression_context),
                    filled_expression_hash,
                    git_hash,
                )
            ],
        )

    def register(self, expression: Union[UnfilledExpression, FilledExpression]) -> bool:
        """Register an unfilled or filled expression in PostgreSQL catalog tables."""
        if isinstance(expression, FilledExpression):
            filled_expression_hash = UnifiedHasher.hash_filled_expression(expression)
            if self._check_filled_expression_exists(filled_expression_hash):
                return True
            self.register(expression.unfilled_expression)
            self._append_filled_expression(expression)
            return True

        if isinstance(expression, UnfilledExpression):
            expression_hash = UnifiedHasher.hash_unfilled_expression(expression)
            if self._check_template_exists(expression_hash):
                return True
            self._append_template(expression)
            return True

        raise ValueError(f"Invalid expression type: {type(expression)!r}")
