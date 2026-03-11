"""
etl-pipeline — Configurable extract-transform-load pipeline
with pluggable sources, transforms, and destinations.
"""

import asyncio
import logging
import argparse
import sys
from pathlib import Path

from core.pipeline_runner import PipelineRunner
from core.registry import PipelineRegistry
from core.config_loader import load_pipeline_config
from core.metrics import MetricsCollector

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
)
logger = logging.getLogger(__name__)


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="Run an ETL pipeline from a YAML config.")
    p.add_argument("pipeline", help="Pipeline name or path to config YAML")
    p.add_argument("--dry-run", action="store_true", help="Extract and transform only — skip loading")
    p.add_argument("--limit", type=int, default=None, help="Max records to process")
    p.add_argument("--since", default=None, help="Only extract records updated since this timestamp")
    p.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    p.add_argument("--output-metrics", default=None, help="Write metrics JSON to this file path")
    return p


async def run(args):
    logging.getLogger().setLevel(args.log_level)

    config = load_pipeline_config(args.pipeline)
    metrics = MetricsCollector(pipeline_name=config["name"])
    registry = PipelineRegistry()
    registry.auto_discover()

    runner = PipelineRunner(
        config=config,
        registry=registry,
        metrics=metrics,
        dry_run=args.dry_run,
        limit=args.limit,
        since=args.since,
    )

    logger.info(f"Starting pipeline '{config['name']}' (dry_run={args.dry_run})")

    try:
        result = await runner.run()
        metrics.finish(success=True)
        logger.info(
            f"Pipeline complete — "
            f"extracted={result.extracted}, "
            f"transformed={result.transformed}, "
            f"loaded={result.loaded}, "
            f"skipped={result.skipped}, "
            f"errors={result.errors}, "
            f"duration={result.duration_seconds:.2f}s"
        )

        if args.output_metrics:
            metrics.write_json(args.output_metrics)

        return 0

    except Exception as exc:
        metrics.finish(success=False, error=str(exc))
        logger.exception(f"Pipeline failed: {exc}")
        return 1


def main():
    parser = build_arg_parser()
    args = parser.parse_args()
    sys.exit(asyncio.run(run(args)))


if __name__ == "__main__":
    main()
