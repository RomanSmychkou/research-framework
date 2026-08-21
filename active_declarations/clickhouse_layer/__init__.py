"""Active declarations SoT gate.

Import path for stage scripts:

    from active_declarations import certified_expressions
    from domain import ComputeLayer, Role

    features = certified_expressions[ComputeLayer.CLICKHOUSE][Role.FEATURE]
    targets = certified_expressions[ComputeLayer.CLICKHOUSE][Role.TARGET]
"""

from __future__ import annotations

from pathlib import Path

import bootstrap_path

bootstrap_path.ensure_src_on_path(Path(__file__))

from active_declarations.clickhouse_layer.feature_declarations import (
    FEATURE_DECLARATIONS,  # noqa: E402
)
from active_declarations.clickhouse_layer.target_declarations import (
    TARGET_DECLARATIONS,  # noqa: E402
)
from active_declarations.shared.catalog import (  # noqa: E402
    EXPRESSIONS_CATALOG,
    certified_expressions,
)
from domain import Role  # noqa: E402

__all__ = [
    "EXPRESSIONS_CATALOG",
    "Role",
    "FEATURE_DECLARATIONS",
    "TARGET_DECLARATIONS",
    "certified_expressions",
]
