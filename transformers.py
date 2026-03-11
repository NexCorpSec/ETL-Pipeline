import hashlib
import logging
import re
from typing import Optional, Any

logger = logging.getLogger(__name__)


class BaseTransform:
    def __init__(self, config: dict):
        self.config = config

    async def apply(self, record: dict) -> Optional[dict]:
        raise NotImplementedError


class FieldMapTransform(BaseTransform):
    """Rename, drop, and reorder fields."""

    async def apply(self, record: dict) -> Optional[dict]:
        mapping   = self.config.get("mapping", {})
        drop      = set(self.config.get("drop", []))
        keep_only = self.config.get("keep_only")

        result = {}
        for key, value in record.items():
            if key in drop:
                continue
            new_key = mapping.get(key, key)
            result[new_key] = value

        if keep_only:
            result = {k: v for k, v in result.items() if k in keep_only}

        return result


class TypeCastTransform(BaseTransform):
    """Cast field values to specified Python types."""

    _CASTERS = {
        "int":   int,
        "float": float,
        "str":   str,
        "bool":  lambda v: str(v).lower() in ("1", "true", "yes"),
    }

    async def apply(self, record: dict) -> Optional[dict]:
        casts = self.config.get("casts", {})
        result = dict(record)

        for field, type_name in casts.items():
            if field not in result:
                continue
            caster = self._CASTERS.get(type_name)
            if not caster:
                logger.warning(f"Unknown cast type '{type_name}' for field '{field}'")
                continue
            try:
                result[field] = caster(result[field]) if result[field] is not None else None
            except (ValueError, TypeError) as exc:
                logger.warning(f"Cast failed for {field}={result[field]!r} → {type_name}: {exc}")
                if self.config.get("strict", False):
                    return None   # drop the record

        return result


class FilterTransform(BaseTransform):
    """Drop records that don't match conditions. Returns None to skip."""

    async def apply(self, record: dict) -> Optional[dict]:
        conditions = self.config.get("conditions", [])

        for cond in conditions:
            field    = cond["field"]
            operator = cond["op"]
            value    = cond["value"]
            actual   = record.get(field)

            match = self._eval(actual, operator, value)
            if not match:
                return None   # skip record

        return record

    def _eval(self, actual: Any, op: str, expected: Any) -> bool:
        if op == "eq":        return actual == expected
        if op == "neq":       return actual != expected
        if op == "gt":        return actual is not None and actual > expected
        if op == "gte":       return actual is not None and actual >= expected
        if op == "lt":        return actual is not None and actual < expected
        if op == "lte":       return actual is not None and actual <= expected
        if op == "in":        return actual in expected
        if op == "not_in":    return actual not in expected
        if op == "contains":  return expected in str(actual or "")
        if op == "regex":     return bool(re.search(expected, str(actual or "")))
        if op == "not_null":  return actual is not None
        if op == "is_null":   return actual is None
        logger.warning(f"Unknown operator '{op}'")
        return True


class DeduplicationTransform(BaseTransform):
    """
    Skip duplicate records within a pipeline run.
    Uses an in-memory set keyed by a hash of specified fields.
    """

    def __init__(self, config: dict):
        super().__init__(config)
        self._seen: set = set()

    async def apply(self, record: dict) -> Optional[dict]:
        key_fields = self.config.get("key_fields")
        if not key_fields:
            return record

        key_values = tuple(str(record.get(f, "")) for f in key_fields)
        fingerprint = hashlib.md5("|".join(key_values).encode()).hexdigest()

        if fingerprint in self._seen:
            return None   # duplicate — drop
        self._seen.add(fingerprint)
        return record


class EnrichTransform(BaseTransform):
    """Add computed or default fields to each record."""

    async def apply(self, record: dict) -> Optional[dict]:
        from datetime import datetime, timezone

        additions = self.config.get("add_fields", {})
        result = dict(record)

        for key, value in additions.items():
            if value == "__now__":
                result[key] = datetime.now(timezone.utc).isoformat()
            elif value == "__pipeline_name__":
                result[key] = self.config.get("pipeline_name", "unknown")
            else:
                result.setdefault(key, value)

        return result
