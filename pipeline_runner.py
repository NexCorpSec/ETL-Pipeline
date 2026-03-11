import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Optional, AsyncIterator

from core.metrics import MetricsCollector
from core.registry import PipelineRegistry

logger = logging.getLogger(__name__)


@dataclass
class PipelineResult:
    extracted: int = 0
    transformed: int = 0
    loaded: int = 0
    skipped: int = 0
    errors: int = 0
    duration_seconds: float = 0.0


class PipelineRunner:
    def __init__(
        self,
        config: dict,
        registry: PipelineRegistry,
        metrics: MetricsCollector,
        dry_run: bool = False,
        limit: Optional[int] = None,
        since: Optional[str] = None,
        batch_size: int = 500,
    ):
        self.config = config
        self.registry = registry
        self.metrics = metrics
        self.dry_run = dry_run
        self.limit = limit
        self.since = since
        self.batch_size = config.get("batch_size", batch_size)

    async def run(self) -> PipelineResult:
        result = PipelineResult()
        start = time.time()

        extractor   = self._build_extractor()
        transforms  = self._build_transforms()
        loader      = self._build_loader()

        batch = []
        async for raw_record in extractor.extract(since=self.since):
            result.extracted += 1
            self.metrics.inc("records_extracted")

            if self.limit and result.extracted > self.limit:
                logger.info(f"Reached limit of {self.limit} records")
                break

            try:
                record = raw_record
                skip = False
                for transform in transforms:
                    record = await transform.apply(record)
                    if record is None:
                        skip = True
                        break

                if skip:
                    result.skipped += 1
                    self.metrics.inc("records_skipped")
                    continue

                result.transformed += 1
                batch.append(record)

                if len(batch) >= self.batch_size:
                    loaded = await self._flush(loader, batch, dry_run=self.dry_run)
                    result.loaded += loaded
                    batch.clear()

            except Exception as exc:
                result.errors += 1
                self.metrics.inc("records_errored")
                logger.error(f"Error processing record: {exc}", exc_info=True)
                if self.config.get("fail_fast", False):
                    raise

        # Flush remaining records
        if batch:
            loaded = await self._flush(loader, batch, dry_run=self.dry_run)
            result.loaded += loaded

        result.duration_seconds = time.time() - start
        return result

    async def _flush(self, loader, batch: list, dry_run: bool) -> int:
        if dry_run:
            logger.info(f"[DRY RUN] Would load {len(batch)} records")
            return 0
        loaded = await loader.load(batch)
        self.metrics.inc("records_loaded", loaded)
        logger.debug(f"Flushed {loaded} records")
        return loaded

    def _build_extractor(self):
        source_cfg = self.config["source"]
        extractor_cls = self.registry.get_extractor(source_cfg["type"])
        return extractor_cls(source_cfg)

    def _build_transforms(self):
        transform_list = self.config.get("transforms", [])
        result = []
        for t_cfg in transform_list:
            transform_cls = self.registry.get_transform(t_cfg["type"])
            result.append(transform_cls(t_cfg))
        return result

    def _build_loader(self):
        dest_cfg = self.config["destination"]
        loader_cls = self.registry.get_loader(dest_cfg["type"])
        return loader_cls(dest_cfg)
