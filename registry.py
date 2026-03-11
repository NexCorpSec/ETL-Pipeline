import importlib
import logging
from pathlib import Path

logger = logging.getLogger(__name__)


class PipelineRegistry:
    """Auto-discovers and registers extractors, transforms, and loaders."""

    def __init__(self):
        self._extractors = {}
        self._transforms = {}
        self._loaders    = {}

    def auto_discover(self):
        from extractors.extractors import (
            PostgresExtractor, CsvExtractor, RestApiExtractor, S3JsonExtractor
        )
        from transformers.transformers import (
            FieldMapTransform, TypeCastTransform, FilterTransform,
            DeduplicationTransform, EnrichTransform
        )
        from loaders.loaders import (
            PostgresLoader, BigQueryLoader, JsonFileLoader, CsvFileLoader
        )

        self._extractors = {
            "postgres":  PostgresExtractor,
            "csv":       CsvExtractor,
            "rest_api":  RestApiExtractor,
            "s3_json":   S3JsonExtractor,
        }
        self._transforms = {
            "field_map":     FieldMapTransform,
            "type_cast":     TypeCastTransform,
            "filter":        FilterTransform,
            "deduplicate":   DeduplicationTransform,
            "enrich":        EnrichTransform,
        }
        self._loaders = {
            "postgres":   PostgresLoader,
            "bigquery":   BigQueryLoader,
            "json_file":  JsonFileLoader,
            "csv_file":   CsvFileLoader,
        }
        logger.info(
            f"Registry loaded: {len(self._extractors)} extractors, "
            f"{len(self._transforms)} transforms, {len(self._loaders)} loaders"
        )

    def get_extractor(self, type_name: str):
        cls = self._extractors.get(type_name)
        if not cls:
            raise ValueError(f"Unknown extractor type: '{type_name}'. Available: {list(self._extractors)}")
        return cls

    def get_transform(self, type_name: str):
        cls = self._transforms.get(type_name)
        if not cls:
            raise ValueError(f"Unknown transform type: '{type_name}'. Available: {list(self._transforms)}")
        return cls

    def get_loader(self, type_name: str):
        cls = self._loaders.get(type_name)
        if not cls:
            raise ValueError(f"Unknown loader type: '{type_name}'. Available: {list(self._loaders)}")
        return cls
