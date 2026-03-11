import csv
import asyncio
import logging
import aiohttp
import asyncpg
from pathlib import Path
from typing import AsyncIterator, Optional
from datetime import datetime

logger = logging.getLogger(__name__)


class BaseExtractor:
    def __init__(self, config: dict):
        self.config = config

    async def extract(self, since: Optional[str] = None) -> AsyncIterator[dict]:
        raise NotImplementedError


class PostgresExtractor(BaseExtractor):
    """
    Streams rows from a PostgreSQL query.
    Supports incremental extraction via an updated_at column.
    """

    async def extract(self, since: Optional[str] = None) -> AsyncIterator[dict]:
        dsn   = self.config["dsn"]
        query = self.config["query"]
        params = []

        if since and self.config.get("incremental_column"):
            col = self.config["incremental_column"]
            query += f" WHERE {col} > $1 ORDER BY {col} ASC"
            params.append(since)

        logger.info(f"PostgresExtractor: connecting to DB")
        conn = await asyncpg.connect(dsn)
        try:
            async with conn.transaction():
                cursor = conn.cursor(query, *params)
                async for row in cursor:
                    yield dict(row)
        finally:
            await conn.close()


class CsvExtractor(BaseExtractor):
    """
    Reads records from one or more CSV files.
    Supports glob patterns and optional column mapping.
    """

    async def extract(self, since: Optional[str] = None) -> AsyncIterator[dict]:
        pattern = self.config["path"]
        delimiter = self.config.get("delimiter", ",")
        encoding  = self.config.get("encoding", "utf-8")
        col_map   = self.config.get("column_map", {})

        files = sorted(Path(".").glob(pattern)) if "*" in pattern else [Path(pattern)]
        logger.info(f"CsvExtractor: reading {len(files)} file(s)")

        for filepath in files:
            with open(filepath, encoding=encoding, newline="") as f:
                reader = csv.DictReader(f, delimiter=delimiter)
                for row in reader:
                    # Apply column rename map
                    yield {col_map.get(k, k): v for k, v in row.items()}
                    await asyncio.sleep(0)   # yield control to event loop


class RestApiExtractor(BaseExtractor):
    """
    Paginates through a REST API endpoint and yields records.
    Supports cursor-based and offset-based pagination.
    """

    async def extract(self, since: Optional[str] = None) -> AsyncIterator[dict]:
        url         = self.config["url"]
        headers     = self.config.get("headers", {})
        record_path = self.config.get("record_path", "data")      # JSON key for records
        pagination  = self.config.get("pagination", "cursor")      # cursor | offset
        page_size   = self.config.get("page_size", 100)

        params: dict = {self.config.get("page_size_param", "limit"): page_size}
        if since:
            params[self.config.get("since_param", "updated_since")] = since

        page = 0
        cursor = None
        total_fetched = 0

        async with aiohttp.ClientSession(headers=headers) as session:
            while True:
                if pagination == "cursor" and cursor:
                    params["cursor"] = cursor
                elif pagination == "offset":
                    params["offset"] = page * page_size

                logger.debug(f"RestApiExtractor: GET {url} params={params}")
                async with session.get(url, params=params) as resp:
                    resp.raise_for_status()
                    body = await resp.json()

                records = body if record_path == "." else body.get(record_path, [])
                if not records:
                    logger.info(f"RestApiExtractor: no more records (fetched {total_fetched})")
                    break

                for record in records:
                    yield record
                    total_fetched += 1

                # Advance pagination
                if pagination == "cursor":
                    cursor = body.get("next_cursor")
                    if not cursor:
                        break
                else:
                    page += 1
                    if len(records) < page_size:
                        break


class S3JsonExtractor(BaseExtractor):
    """
    Reads newline-delimited JSON files from an S3 bucket prefix.
    """

    async def extract(self, since: Optional[str] = None) -> AsyncIterator[dict]:
        import boto3
        import json

        bucket = self.config["bucket"]
        prefix = self.config.get("prefix", "")

        s3 = boto3.client("s3")
        paginator = s3.get_paginator("list_objects_v2")

        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if since:
                    last_modified = obj["LastModified"].isoformat()
                    if last_modified <= since:
                        continue

                logger.debug(f"S3JsonExtractor: reading s3://{bucket}/{key}")
                response = s3.get_object(Bucket=bucket, Key=key)
                body = response["Body"].read().decode("utf-8")

                for line in body.splitlines():
                    line = line.strip()
                    if line:
                        yield json.loads(line)
                        await asyncio.sleep(0)
