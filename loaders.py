import asyncio
import csv
import json
import logging
from pathlib import Path
from typing import List

logger = logging.getLogger(__name__)


class BaseLoader:
    def __init__(self, config: dict):
        self.config = config

    async def load(self, batch: List[dict]) -> int:
        raise NotImplementedError


class PostgresLoader(BaseLoader):
    """
    Upserts a batch of records into PostgreSQL using INSERT … ON CONFLICT.
    """

    async def load(self, batch: List[dict]) -> int:
        import asyncpg

        if not batch:
            return 0

        dsn        = self.config["dsn"]
        table      = self.config["table"]
        conflict   = self.config.get("conflict_columns", [])
        on_conflict = self.config.get("on_conflict", "update")   # update | ignore

        columns = list(batch[0].keys())
        placeholders = ", ".join(f"${i+1}" for i in range(len(columns)))
        col_list     = ", ".join(columns)

        if conflict and on_conflict == "update":
            update_cols = [c for c in columns if c not in conflict]
            update_expr = ", ".join(f"{c} = EXCLUDED.{c}" for c in update_cols)
            conflict_clause = (
                f"ON CONFLICT ({', '.join(conflict)}) DO UPDATE SET {update_expr}"
                if update_cols else
                f"ON CONFLICT ({', '.join(conflict)}) DO NOTHING"
            )
        elif conflict and on_conflict == "ignore":
            conflict_clause = f"ON CONFLICT ({', '.join(conflict)}) DO NOTHING"
        else:
            conflict_clause = ""

        sql = f"INSERT INTO {table} ({col_list}) VALUES ({placeholders}) {conflict_clause}"

        conn = await asyncpg.connect(dsn)
        try:
            rows = [[r.get(col) for col in columns] for r in batch]
            await conn.executemany(sql, rows)
            logger.info(f"PostgresLoader: upserted {len(batch)} rows into {table}")
            return len(batch)
        finally:
            await conn.close()


class BigQueryLoader(BaseLoader):
    """
    Streams rows into a BigQuery table using the streaming insert API.
    Falls back to load jobs for large batches.
    """

    async def load(self, batch: List[dict]) -> int:
        from google.cloud import bigquery

        project  = self.config["project"]
        dataset  = self.config["dataset"]
        table_id = self.config["table"]
        threshold = self.config.get("streaming_threshold", 1000)

        client = bigquery.Client(project=project)
        full_table = f"{project}.{dataset}.{table_id}"

        if len(batch) <= threshold:
            errors = client.insert_rows_json(full_table, batch)
            if errors:
                logger.error(f"BigQuery insert errors: {errors}")
                return len(batch) - len(errors)
        else:
            # Use load job for large batches
            job = client.load_table_from_json(batch, full_table)
            job.result()   # wait for completion

        logger.info(f"BigQueryLoader: loaded {len(batch)} rows → {full_table}")
        return len(batch)


class JsonFileLoader(BaseLoader):
    """Writes records to newline-delimited JSON (NDJSON) files."""

    def __init__(self, config: dict):
        super().__init__(config)
        self._file = None
        self._path = Path(config["path"])
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._mode = config.get("mode", "append")   # append | overwrite

    async def load(self, batch: List[dict]) -> int:
        mode = "w" if self._mode == "overwrite" else "a"
        with open(self._path, mode, encoding="utf-8") as f:
            for record in batch:
                f.write(json.dumps(record, default=str) + "\n")
        logger.info(f"JsonFileLoader: wrote {len(batch)} records → {self._path}")
        return len(batch)


class CsvFileLoader(BaseLoader):
    """Writes records to a CSV file."""

    async def load(self, batch: List[dict]) -> int:
        if not batch:
            return 0

        path = Path(self.config["path"])
        path.parent.mkdir(parents=True, exist_ok=True)
        mode = "w" if self.config.get("mode", "append") == "overwrite" else "a"
        write_header = not path.exists() or mode == "w"

        with open(path, mode, newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(batch[0].keys()))
            if write_header:
                writer.writeheader()
            writer.writerows(batch)

        logger.info(f"CsvFileLoader: wrote {len(batch)} rows → {path}")
        return len(batch)
