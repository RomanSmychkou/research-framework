import hashlib
import json
from datetime import datetime
from typing import Any, Mapping, Tuple

from domain import FilledExpression, UnfilledExpression


class UnifiedHasher:
    """Define stable hashing signatures used by the pipeline."""

    @staticmethod
    def _serialize_context(expression_context: Mapping[str, Any]) -> str:
        def _serialize_context(value: object) -> object:
            if hasattr(value, "_asdict"):
                return value._asdict()
            if isinstance(value, dict):
                return {
                    str(key): _serialize_context(item) for key, item in value.items()
                }
            if isinstance(value, (list, tuple)):
                return [_serialize_context(item) for item in value]
            if isinstance(value, (str, int, float, bool)) or value is None:
                return value
            return str(value)

        return json.dumps(
            _serialize_context(dict(expression_context)),
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )

    @staticmethod
    def hash_filled_expression(filled_expression: FilledExpression) -> str:
        """ SHA256(unfilled_expression_hash, parent_hashes, expression_context) """
        parents = filled_expression.expression_context.get("parents", ())
        parent_hashes = sorted(
            UnifiedHasher.hash_filled_expression(parent)
            for parent in parents
        )
        data_to_hash = {
            # Role is excluded because the same expression can be computed for
            # more than one role.
            "unfilled_expression_hash": UnifiedHasher.hash_unfilled_expression(filled_expression.unfilled_expression),
            "parent_hashes": ",".join(parent_hashes),
            "expression_context": UnifiedHasher._serialize_context(filled_expression.expression_context),
        }
        joined_data = '|'.join(f"{key}={value}" for key, value in data_to_hash.items())
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()

        return hashed_data

    @staticmethod
    def hash_unfilled_expression(unfilled_expression: UnfilledExpression) -> str:
        """Return a stable hash for an UnfilledExpression."""
        required_params_serialized = sorted(
            ".".join(path) for path in unfilled_expression.required_params
        )
        fn = unfilled_expression.unfilled_function
        data_to_hash = {
            # repr() of a Python function contains its memory address.
            "unfilled_function": f"{fn.__module__}.{fn.__qualname__}" if hasattr(fn, "__qualname__") else repr(fn),
            "required_params": ",".join(required_params_serialized),
        }
        joined_data = '|'.join(f"{key}={value}" for key, value in data_to_hash.items())
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()
        return hashed_data


    @staticmethod
    def hash_metric_instance(metric: Any) -> str:
        # TODO: define the canonical MetricInstance serialization.
        raise NotImplementedError("MetricInstance hashing is not implemented")

    @staticmethod
    def hash_instance(entity: Any) -> str:
        """Return the canonical hash for an EntityInstance."""
        # TODO: implement after MetricInstance becomes part of the model.
        raise NotImplementedError("EntityInstance hashing is not implemented")

    @staticmethod
    def hash_certifier_session() -> str:
        """Return a SHA-256 identifier for the current certifier session."""
        return hashlib.sha256(datetime.now().isoformat().encode()).hexdigest()

    @staticmethod
    def hash_chunk(
        symbol: str,
        chunk_type: Any,
        chunk_subtype: Any,
        chunk_start: Any,
        chunk_end: Any,
        ) -> str:
        # Hash the symbol, chunk type, subtype, and temporal boundaries.
        data_to_hash = {
            "symbol": symbol,
            "chunk_type": chunk_type,
            "chunk_subtype": chunk_subtype,
            "chunk_start": chunk_start,
            "chunk_end": chunk_end,
        }
        joined_data = '|'.join(f"{key}={value}" for key, value in data_to_hash.items())
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()
        return hashed_data

    @staticmethod
    def hash_trimmed_chunk(
        symbol: str,
        original_start: Any,
        original_end: Any,
        trimmed_start: Any,
        trimmed_end: Any,
        purge_seconds: Any,
        embargo_seconds: Any,
        buffer_gap_seconds: Any,
        ) -> str:
        #sha256(symbol, original_start, original_end, trimmed_start, trimmed_end)
        data_to_hash = {
            "symbol": symbol,
            "original_start": original_start,
            "original_end": original_end,
            "trimmed_start": trimmed_start,
            "trimmed_end": trimmed_end,
            "purge_seconds": purge_seconds,
            "embargo_seconds": embargo_seconds,
            "buffer_gap_seconds": buffer_gap_seconds,
        }
        joined_data = '|'.join(f"{key}={value}" for key, value in data_to_hash.items())
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()
        return hashed_data

    @staticmethod
    def hash_process_execution(
        process_type: Any,
        config_hash: str,
        result_hash: str,
        ) -> str:
        #SHA256(process_type, config_hash, result_hash)
        data_to_hash = {
            "process_type": process_type,
            "config_hash": config_hash,
            "result_hash": result_hash,
        }
        joined_data = '|'.join(f"{key}={value}" for key, value in data_to_hash.items())
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()
        return hashed_data

    @staticmethod
    def hash_process_config(process_type: str, config_serialized: str) -> str:
        #SHA256(process_type, config_serialized)
        data_to_hash = {
            "process_type": process_type,
            "config_serialized": config_serialized,
        }
        joined_data = '|'.join(f"{key}={value}" for key, value in data_to_hash.items())
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()
        return hashed_data

    @staticmethod
    def hash_execution_result(child_hashes: Tuple[str, ...]) -> str:
        #SHA256(all child_hashes)
        joined_data = ','.join(sorted(child_hashes))
        hashed_data = hashlib.sha256(joined_data.encode()).hexdigest()
        return hashed_data
