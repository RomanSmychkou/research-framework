from __future__ import annotations

import enum
import re
from dataclasses import dataclass
from enum import Enum
from string import Formatter
from typing import Any, Callable

from .temporal import (
    RelativeTemporalBounds,
    TemporalClassification,
    TemporalRange,
)

_FIELD_PART = re.compile(r"(?:^|\.)([A-Za-z_][A-Za-z0-9_]*)|\[([^\]]+)\]")


class Role(enum.Enum):
    FEATURE = "feature"
    TARGET = "target"

    SECONDARY = "secondary"


class ComputeLayer(str, Enum):
    POLARS = "polars"
    CLICKHOUSE = "clickhouse"


@dataclass(frozen=True)
class SQLExpression:
    _expr: str

    def __init__(self, expression: str) -> None:
        object.__setattr__(self, "_expr", str(expression))

    def __repr__(self) -> str:
        return self._expr

    def __str__(self) -> str:
        return self._expr

    def __call__(self, **kwargs: Any) -> "SQLExpression":
        return SQLExpression(self._expr.strip().format(**kwargs))


def parse_formattable_str_context(
    expression: SQLExpression,
) -> frozenset[tuple[str, ...]]:
    paths: set[tuple[str, ...]] = set()
    for _, field_name, _, _ in Formatter().parse(str(expression)):
        if field_name is None:
            continue
        path: list[str] = []
        for match in _FIELD_PART.finditer(field_name):
            attribute, item = match.groups()
            path.append(attribute or item.strip("'\""))
        if path:
            paths.add(tuple(path))
    return frozenset(paths)


@dataclass(frozen=True, kw_only=True)
class UnfilledExpression:
    unfilled_function: Callable
    required_params: frozenset[tuple[str, ...]]
    compute_layer: ComputeLayer

    def __init__(
        self,
        unfilled_function: Callable,
        required_params: frozenset[tuple[str, ...]] | None = None,
        compute_layer: ComputeLayer = ComputeLayer.POLARS,
    ):
        object.__setattr__(self, "unfilled_function", unfilled_function)
        object.__setattr__(
            self,
            "required_params",
            frozenset() if required_params is None else required_params,
        )
        object.__setattr__(self, "compute_layer", compute_layer)

    def __post_init__(self):
        if not self.unfilled_function:
            raise ValueError("UnfilledExpression: unfilled_function can not be None")

        if not isinstance(self.compute_layer, ComputeLayer):
            raise TypeError(
                "UnfilledExpression: compute_layer must be a ComputeLayer"
            )

        if self.required_params:
            for path in self.required_params:
                if not isinstance(path, tuple) or not path or not all(
                    isinstance(segment, str) and segment for segment in path
                ):
                    raise TypeError(
                        "UnfilledExpression: required_params must be a frozenset of non-empty string tuples"
                    )


    def fill_expression(self,
    expression_context: dict
    ) -> FilledExpression:
        return FilledExpression(unfilled_expression=self, expression_context=expression_context)


def _has_path(root: object, path: tuple[str, ...]) -> bool:
    current = root
    for segment in path:
        if isinstance(current, dict):
            if segment not in current:
                return False
            current = current[segment]
            continue
        if not hasattr(current, segment):
            return False
        current = getattr(current, segment)
    return True


@dataclass(init=False, frozen=True)
class FilledExpression:
    unfilled_expression: UnfilledExpression
    expression_context: dict  # Required parent links and temporal bounds.

    def __init__(
        self,
        unfilled_expression: UnfilledExpression,
        expression_context: dict,
        role_override: Role | None = None,
    ) -> None:

        if role_override is not None:
            expression_context["role"] = role_override
        object.__setattr__(self, "unfilled_expression", unfilled_expression)
        object.__setattr__(self, "expression_context", expression_context)

        self.__post_init__()

    def __post_init__(self) -> None:
        if self.role is not None and not isinstance(self.role, Role):
            raise ValueError(f"FilledExpression: invalid role: {self.role}")

        missing_paths = sorted(
            path
            for path in self.unfilled_expression.required_params
            if not _has_path(self.expression_context, path)
        )
        if missing_paths:
            missing = ", ".join(".".join(path) for path in missing_paths)
            raise ValueError(
                "FilledExpression context misses required paths: "
                f"{missing}"
            )

        if "temporal_bounds" not in self.expression_context:
            raise ValueError(
                "FilledExpression: 'temporal_bounds' is not in expression_context"
            )

        temporal_bounds = self.expression_context["temporal_bounds"]
        if not isinstance(temporal_bounds, RelativeTemporalBounds):
            raise TypeError(
                "FilledExpression: expression_context['temporal_bounds'] "
                f"must be RelativeTemporalBounds, got {type(temporal_bounds).__name__}"
            )

        parents = self.expression_context.get("parents", ())
        compute_layer = self.unfilled_expression.compute_layer
        for parent in parents:
            if not isinstance(parent, FilledExpression):
                # TODO: implement raw-source link support in parent dependencies.
                raise NotImplementedError(
                    "FilledExpression parents currently support only FilledExpression instances"
                )
            if parent.unfilled_expression.compute_layer != compute_layer:
                raise ValueError(
                    "FilledExpression compute layer must match all parent "
                    "compute layers"
                )

    @property
    def role(self) -> Role:
        return self.expression_context.get("role", self._default_role)

    @property
    def _default_role(self) -> Role:
        if self.temporal_classification == TemporalClassification.LEADING:
            return Role.TARGET
        elif self.temporal_classification == TemporalClassification.LAGGING:
            return Role.FEATURE
        elif self.temporal_classification == TemporalClassification.OVERLAPPING:
            # Default to feature for overlapping expressions; revisit if the
            # role model distinguishes this case explicitly.
            return Role.FEATURE
        else:
            raise ValueError("Default role is not defined for temporal classification: {self.temporal_classification}")

    @property
    def temporal_bounds(self) -> RelativeTemporalBounds:
        return self.expression_context["temporal_bounds"]

    def reverse_temporal(self) -> "FilledExpression":
        """Return a copy with lagging and leading bounds exchanged."""

        expression_context = self.expression_context.copy()
        expression_context["temporal_bounds"] = self.temporal_bounds.reverse()
        expression_context.pop("role", None)
        return self.__class__(unfilled_expression=self.unfilled_expression, expression_context=expression_context)

    @property
    def lagging_bounds(self) -> TemporalRange:
        return self.temporal_bounds.lagging_bounds

    @property
    def leading_bounds(self) -> TemporalRange:
        return self.temporal_bounds.leading_bounds

    @property
    def temporal_classification(self) -> TemporalClassification:
        has_lagging = not self.lagging_bounds.is_empty()
        has_leading = not self.leading_bounds.is_empty()

        if has_lagging and has_leading:
            return TemporalClassification.OVERLAPPING
        if has_lagging:
            return TemporalClassification.LAGGING
        if has_leading:
            return TemporalClassification.LEADING
        raise ValueError("Temporal classification is not defined")

    def compile(self) -> "FilledExpression":
        return self.unfilled_expression.unfilled_function(**self.expression_context)

    # ADDITIONAL OR SELECTIONAL
    @property
    def summary_lookback_ms(self) -> int:
        cache_attr = "_summary_lookback_ms_cache"
        if not hasattr(self, cache_attr):
            parent_max_lookback_ms = max(
                (
                    parent.summary_lookback_ms
                    for parent in self.expression_context.get("parents", ())
                ),
                default=0,
            )
            object.__setattr__(
                self,
                cache_attr,
                self.lagging_bounds.end_ms + parent_max_lookback_ms,
            )
        return getattr(self, cache_attr)

    @property
    def summary_lookforward_ms(self) -> int:
        cache_attr = "_summary_lookforward_ms_cache"
        if not hasattr(self, cache_attr):
            parent_max_lookforward_ms = max(
                (
                    parent.summary_lookforward_ms
                    for parent in self.expression_context.get("parents", ())
                ),
                default=0,
            )
            object.__setattr__(
                self,
                cache_attr,
                self.leading_bounds.end_ms + parent_max_lookforward_ms,
            )
        return getattr(self, cache_attr)


@dataclass(frozen=True)
class ComputeableExpression:
    filled_expression: FilledExpression
    bounded_to: Any


@dataclass(frozen=True)
class ComputedExpression:
    filled_expression: FilledExpression
    bounded_to: Any
    instance_value: Any
