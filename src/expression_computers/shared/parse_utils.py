from __future__ import annotations

from typing import Any, Sequence

from domain import FilledExpression, Materialized, Role
from expression_computers.clickhouse.config import COMPUTABLE_ROLES

_ENTITY_TYPE_BY_VALUE = {t.value: t for t in COMPUTABLE_ROLES}


def parse_entity_roles(raw: Sequence[str]) -> list[Role]:
    """Parse CLI entity-type tokens; preserve order, drop duplicates."""
    selected: list[Role] = []
    seen: set[Role] = set()
    for token in raw:
        key = str(token).strip().lower()
        role = _ENTITY_TYPE_BY_VALUE.get(key)
        if role is None:
            allowed = ", ".join(t.value for t in COMPUTABLE_ROLES)
            raise SystemExit(f"unknown entity type {token!r}; allowed: {allowed}")
        if role not in seen:
            selected.append(role)
            seen.add(role)
    if not selected:
        raise SystemExit("--entity-types must select at least one type")
    return selected


def require_certified_expressions(
    items: Sequence[Any],
    *,
    allowed_roles: Sequence[Role] | None = None,
) -> list[Materialized[FilledExpression]]:
    """Reject any entity-related object that is not wrapped in Materialized."""
    if not isinstance(items, Sequence) or isinstance(items, (str, bytes)):
        raise TypeError(
            f"expected a sequence of Materialized entities, got {type(items)!r}"
        )

    allowed = set(allowed_roles) if allowed_roles is not None else None
    verified: list[Materialized[FilledExpression]] = []
    for index, item in enumerate(items):
        if not isinstance(item, Materialized):
            raise TypeError(
                f"entities[{index}] must be Materialized[...], got {type(item)!r}. "
                "Import only certified_expressions from active_declarations."
            )
        entity = item.entity
        if not isinstance(entity, FilledExpression):
            raise TypeError(
                f"entities[{index}].entity must be FilledExpression, "
                f"got {type(entity)!r}"
            )
        if allowed is not None and entity.role not in allowed:
            raise TypeError(
                f"expressions[{index}] has role {entity.role}, "
                f"allowed={sorted(t.value for t in allowed)}"
            )
        verified.append(item)
    return verified
