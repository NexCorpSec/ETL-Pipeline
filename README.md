# etl-pipeline

A configurable extract-transform-load framework with pluggable sources, transforms, and destinations.

## Stack
- Python 3.12+
- asyncio-native streaming — handles millions of records without loading into memory
- YAML-driven pipeline configuration

## Quickstart

```bash
pip install -r requirements.txt
python main.py pipelines/orders_to_warehouse.yml
```

## CLI Options

```
python main.py PIPELINE [options]

Options:
  --dry-run           Extract and transform only, skip loading
  --limit N           Process at most N records
  --since TIMESTAMP   Incremental load — only records updated after this time
  --log-level LEVEL   DEBUG | INFO | WARNING | ERROR
  --output-metrics    Write metrics JSON to file
```

## Extractors

| Type | Description |
|------|-------------|
| `postgres` | Stream rows from a SQL query with optional incremental column |
| `csv` | Read one or more CSV files (supports glob) |
| `rest_api` | Paginate through a REST endpoint (cursor or offset) |
| `s3_json` | Read NDJSON files from an S3 bucket prefix |

## Transforms (composable, applied in order)

| Type | Description |
|------|-------------|
| `filter` | Drop records that don't match conditions |
| `field_map` | Rename, drop, or keep-only fields |
| `type_cast` | Cast field values to int, float, str, bool |
| `deduplicate` | Skip duplicate records by key fields |
| `enrich` | Add computed fields (`__now__`, `__pipeline_name__`) |

## Loaders

| Type | Description |
|------|-------------|
| `postgres` | Upsert via `INSERT … ON CONFLICT` |
| `bigquery` | Stream insert or load job |
| `json_file` | Write NDJSON to disk |
| `csv_file` | Write CSV to disk |

## Pipeline Config (`pipelines/*.yml`)

```yaml
name: my_pipeline
batch_size: 1000
fail_fast: false

source:
  type: postgres
  dsn: "${DB_URL}"
  query: "SELECT * FROM events"
  incremental_column: updated_at

transforms:
  - type: filter
    conditions:
      - { field: status, op: eq, value: active }
  - type: enrich
    add_fields:
      _loaded_at: __now__

destination:
  type: bigquery
  project: my-project
  dataset: warehouse
  table: events
```
