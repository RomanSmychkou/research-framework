"""Compile a FilledExpression to SQL, optionally overriding where_clause."""

from __future__ import annotations

from domain import FilledExpression


def render_expression_sql(
    expression: FilledExpression,
    *,
    where_clause: str | None = None,
) -> str:
    if where_clause is None:
        return str(expression.compile())
    context = expression.expression_context.copy()
    context["where_clause"] = where_clause
    batched = expression.__class__(
        unfilled_expression=expression.unfilled_expression,
        expression_context=context,
    )
    return str(batched.compile())
