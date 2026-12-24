# Data platform

Synthetic Home Credit data, the `bronze` loader, the dbt project `credit_platform`
(silver, gold, SCD2 snapshot, MetricFlow semantic layer) and the training snapshot export.
Names and schemas follow [the platform contract](../docs/architecture/PLATFORM_CONTRACT.md).

| Path | Contents |
|---|---|
| `generation/` | deterministic, sharded generator of the seven source tables |
| `ingestion/` | `bronze` loader, Kaggle adapter, snapshot export, metric publisher, `sql/` DDL |
| `dbt/` | models, snapshot, tests, unit tests, exposures, semantic models and saved query |
| `contracts/` | gold table contracts and their validator |

## Run

All commands run from the repository root. The warehouse is read from
`WAREHOUSE_HOST/PORT/USER/PASSWORD/DB` (database encoding UTF8; create the database first).

```bash
uv sync --project data_platform && source data_platform/.venv/bin/activate

python -m data_platform.generation --rows 5000 --seed 42 --shards 8 --workers 4 --out /tmp/landing
python -m data_platform.ingestion load --source /tmp/landing --batch-id b1
python -m data_platform.ingestion load --source /tmp/landing/late --batch-id b1-late

export DBT_PROFILES_DIR=$PWD/data_platform/dbt
(cd data_platform/dbt && dbt build && dbt source freshness && mf validate-configs)
(cd data_platform/dbt && mf query --saved-query monthly_application_risk)

python -m data_platform.ingestion publish-metrics        # gold.metric_daily
python -m data_platform.contracts.validate               # contracts vs warehouse
python -m data_platform.ingestion export-snapshot --dest /tmp/snapshots
```

Without `--dest`, snapshots go to `s3://$LAKE_BUCKET/snapshots/training/<snapshot_id>/`.
`load` and `export-snapshot` accept `s3://` locations (`S3_ENDPOINT_URL`, `AWS_*`).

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

## Behaviour worth knowing

- A batch loads once: the same `batch_id` with the same manifest is skipped, with a different
  one it is rejected. Loads are recorded in `ops.ingestion_batches`.
- Silver keeps the latest delivery per business key; exact duplicates disappear.
- Gold facts and features use only history known at application time (`days_* <= 0`,
  `months_balance <= 0`; an instalment paid after the application is left out).
- Late payment means paid after the due day; instalments without a payment date are unknown
  and excluded from the rate.
- `created_at` is the load time of the newest contributing record. It is excluded from the
  `snapshot_id` hash, so the same data gives the same snapshot in any warehouse.
- Snapshot splits are 70/15/15 by `event_timestamp`; `score.parquet` holds unlabelled rows.
- Incremental models fail on schema changes: run `dbt build --full-refresh` after one.
- `mf` reads `dbt/target/semantic_manifest.json` only, so leave `DBT_TARGET_PATH` unset for manual
  `mf` commands. `publish-metrics` parses and queries a private copy of the project.

## Tests

```bash
uv run --project data_platform pytest tests/data_platform
```

Database tests create a scratch database on `WAREHOUSE_HOST` if set, otherwise start a
temporary PostgreSQL server from the local binaries.
