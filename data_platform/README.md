# Data platform

Synthetic Home Credit data, the `bronze` loader, the dbt project `credit_platform`
(silver, gold, SCD2 snapshot, MetricFlow semantic layer), the training snapshot export and the
copy of published metrics to Postgres. ClickHouse is the warehouse and dbt compute; PostgreSQL
holds application state. Names follow [the platform contract](../docs/architecture/PLATFORM_CONTRACT.md).

| Path | Contents |
|---|---|
| `generation/` | deterministic, sharded generator of the seven source tables |
| `ingestion/` | loader, Kaggle adapter, snapshot export, metric and serving publishers |
| `ingestion/sql/clickhouse/`, `ingestion/sql/app_db/` | warehouse and Postgres DDL |
| `dbt/` | models, snapshot, tests, unit tests, exposures, semantic models and saved query |
| `contracts/` | gold table contracts (logical types) and their validator |

## Run

All commands run from the repository root.

| Variables | Server |
|---|---|
| `CLICKHOUSE_HOST/PORT/USER/PASSWORD` (HTTP port) | ClickHouse 26.12 |
| `APP_DB_HOST/PORT/USER/PASSWORD/NAME` | PostgreSQL; create the database first, encoding UTF8 |

```bash
uv sync --project data_platform && source data_platform/.venv/bin/activate

python -m data_platform.generation --rows 5000 --seed 42 --shards 8 --workers 4 --out /tmp/landing
python -m data_platform.ingestion load --source /tmp/landing --batch-id b1
python -m data_platform.ingestion load --source /tmp/landing/late --batch-id b1-late

export DBT_PROFILES_DIR=$PWD/data_platform/dbt
(cd data_platform/dbt && dbt build && dbt source freshness && mf validate-configs)
(cd data_platform/dbt && mf query --saved-query monthly_application_risk)

python -m data_platform.ingestion publish-metrics        # ClickHouse gold.metric_daily
python -m data_platform.contracts.validate               # contracts vs warehouse
python -m data_platform.ingestion publish-serving        # Postgres serving.metric_daily
python -m data_platform.ingestion export-snapshot --dest /tmp/snapshots
```

Without `--dest`, snapshots go to `s3://$LAKE_BUCKET/snapshots/training/<snapshot_id>/`.
`load` and `export-snapshot` accept `s3://` locations (`S3_ENDPOINT_URL`, `AWS_*`).
`python -m data_platform.ingestion init` creates the databases and tables without loading.

## Generated data

Output is byte-identical for the same parameters and seed, whatever `--workers` is (the
shard count is part of the parameters). `manifest.json` records every injected defect:
exact duplicates, rows delivered late (the separate `late/` batch), history rows dated after
the application, null cells, the `days_employed = 365243` sentinel and unlabelled
applications. Each rate is a CLI option (`--help`). Default risk depends on the external
scores, affordability ratios, late instalments and overdue bureau credit.

## Real Kaggle files

```bash
python -m data_platform.ingestion prepare-kaggle --input <kaggle_csv_dir> --out /tmp/landing
python -m data_platform.ingestion load --source /tmp/landing --batch-id kaggle
```

**`application_date` is synthetic.** Kaggle publishes only day offsets, so the date is a hash
of `sk_id_curr` spread over 2023-01-01..2025-12-31. It makes point-in-time joins and
chronological splits reproducible; it says nothing about when an application was really made.

## Loading

ClickHouse has no multi-statement transactions. Each table of a batch is inserted into a
staging table, counted, and moved over the batch's partition with `REPLACE PARTITION`;
`ops.ingestion_batches` is written last. A load that fails anywhere is run again, and replaces
whatever had made it in. A completed batch is skipped; the same `batch_id` with other content
is rejected. Tables are replaced one at a time, so do not run dbt while a load is in progress.

## Warehouse behaviour worth knowing

- Sessions set `join_use_nulls=1` (an unmatched join is null, not 0) and
  `enable_extended_results_for_datetime_functions=1` (otherwise date truncation, which
  MetricFlow uses for time grains, clamps dates before 1970). See `dbt/profiles.yml`.
- Division is guarded with `nullIf`; ClickHouse would return `inf`.
- Float sums in features add the sorted values (`macros/aggregates.sql`), so a rebuild gives
  identical bits and the same `snapshot_id`.
- Silver keeps the latest delivery per business key; exact duplicates disappear. Incremental
  models use `delete_insert` and fail on schema changes (`dbt build --full-refresh`).
- Gold facts and features use only history known at application time (`days_* <= 0`,
  `months_balance <= 0`; an instalment paid after the application is left out).
- Late payment means paid after the due day; instalments without a payment date are unknown
  and excluded from the rate.
- `gold.feat_applicant_credit` is ordered by `(sk_id_curr, event_timestamp)` for Feast.
  `created_at` is the load time of the newest contributing record and is excluded from the
  `snapshot_id` hash.
- Snapshot splits are 70/15/15 by `event_timestamp`; `score.parquet` holds unlabelled rows.
- `publish-serving` replaces the table with delete and insert in one transaction: readers see
  the old rows or the new ones, and grants stay.
- `mf` reads `dbt/target/semantic_manifest.json` only, so leave `DBT_TARGET_PATH` unset for
  manual `mf` commands. `publish-metrics` works on a private copy of the project.

## Tests

```bash
CLICKHOUSE_BINARY=/path/to/clickhouse uv run --project data_platform pytest tests/data_platform
```

The database tests start a temporary ClickHouse server (from `CLICKHOUSE_BINARY` or
`clickhouse` on `PATH`) and a temporary PostgreSQL server; without the binaries they are
skipped. Metric tests compare MetricFlow results with hand-written SQL.
