# Data platform

Synthetic Home Credit data, the `bronze` loader, the dbt project `credit_platform`
(silver, gold, SCD2 snapshot, MetricFlow semantic layer, the agents' search context), the training snapshot export, the
copy of published metrics to Postgres and the stream that feeds the online feature store. ClickHouse is the warehouse and dbt compute; PostgreSQL
holds application state. Names follow [the platform contract](../docs/architecture/PLATFORM_CONTRACT.md).

| Path | Contents |
|---|---|
| `generation/` | deterministic, sharded generator of the seven source tables |
| `ingestion/` | loader, Kaggle adapter, snapshot export, metric and serving publishers |
| `ingestion/sql/clickhouse/`, `ingestion/sql/app_db/` | warehouse and Postgres DDL |
| `dbt/` | models, snapshot, tests, unit tests, exposures, semantic models and saved query |
| `semantic/` | `semantic-mcp`: governed metrics and `search_context` over MCP |
| `streaming/` | the loan system stand-in, the Flink job and the feature writer |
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

python -m data_platform.ingestion load-policies          # credit policies -> bronze.policy_sections

export DBT_PROFILES_DIR=$PWD/data_platform/dbt
(cd data_platform/dbt && dbt deps)                        # the pinned package of packages.yml, once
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

## Online features

The model reads its 43 features from Feast only. Each view has one producer
(`ai_platform/features/names.py`), and the feature service `credit_underwriting` is all three:

| View | Features | Producer |
|---|---|---|
| `applicant_application` | 30: the application and what is derived from it | CDC of `record.application` -> Flink -> `credit.application-features` -> feature writer -> Feast push |
| `applicant_bureau_realtime` | 6: the bureau history | CDC of `record.bureau`, `record.bureau_balance` -> Flink -> `credit.bureau-features` -> feature writer -> Feast push |
| `applicant_history` | 7: earlier loans with the lender | dp2 runs `materialize` from `gold.feat_applicant_credit` after dbt |

- An applicant is known once the stream has delivered the application. A view without a row gives zero for counts and
  sums and null for the rest, as gold does (`ai_platform/features/online.py`).
- The application features are computed twice, by dbt and by `streaming/core.py`.
  `tests/data_platform/test_feature_parity.py` holds them to the same bits: change both together.
- The writer records each row in ClickHouse (`stream.application_features`, `stream.bureau_features`) before it pushes
  it, and moves the pushed timestamp forward where needed, because Feast drops a push that is not newer.
- A deleted application keeps its last online row: a push cannot delete.
- Feast 0.69 stores nothing, yet answers 200, when no row of a push has any value. Only an application that states
  nothing at all can be lost this way.
- A lost online store: run `materialize`, then stop the writer and reset the consumer group `feature-writer` to the
  earliest offsets. Both feature topics are compacted, so they still hold the last row of every applicant.

## Search context for agents

MetricFlow is the only source of numbers. The text an agent reads is modelled with
[`dbt_context_engineering`](https://docs.getdbt.com/blog/dbt-context-engineering) (tag 0.2.0, pinned by commit; installed
into the images at build time). The package has no ClickHouse support, so `dbt/macros/context_engineering/` implements the
macros it dispatches. An external model reads this text: no applicant data may enter the `context` database.

| Model in `context` | Holds |
|---|---|
| `documents` | policy sections (from `bronze`), one document per offered metric and per described gold model (both from the dbt graph) |
| `sentences` | `split_sentences`; a sentence ends at `.`, `!` or `?` before white space, so `3.5` stays whole |
| `chunks` | `chunk` and `attach_metadata`; tested with `grounded` (verbatim in the source) and `no_oversized_chunks` |
| `chunk_embeddings` | `embed`, incremental: only new or changed chunks, all of them after a model change; deleted ones are removed |
| `knowledge_base` | `knowledge_base()`; what `search_context` searches with `vector_search` |

The package's `generate`, `classify`, `extract` and `ai_agg` are not implemented here and raise its own error.
`audit` and `monitoring` models are disabled. A test that fails on `no_oversized_chunks` means one sentence pushed a
chunk past `chunk_target_tokens` (256): split the sentence or raise the variable.

**Embedding model.** `EMBEDDING_MODEL` must be the same for `dbt build` and `semantic-mcp`.

- `local-hashing-v2` (default): 2048 numbers from hashed words, word pairs and 4 to 5 character pieces of words,
  computed in SQL. Free, offline and deterministic. Other word forms and spellings still match ("affordable",
  "utilization"), but it is lexical and knows no synonyms: "rejection letter" does not find the notice of decline,
  nor "bots" the rule for automated assistants. It is not the `local-hashing-v1` of the kagent RAG.
- Any other name calls ClickHouse `aiEmbed` and is billed by the provider. Also set `AI_FUNCTIONS_ENABLED=true` for dbt
  and `semantic-mcp`, and set `SEARCH_CONTEXT_MIN_SCORE` for the model's scale (default 0.5; 0.16 for the local one).
  `EMBEDDING_CREDENTIALS` (default `embedding_api`) names a ClickHouse named collection with `provider`, `endpoint` and
  `api_key`, to be defined in the server configuration or with `CREATE NAMED COLLECTION`. The account that builds and the
  one that searches need `AI FUNCTIONS` and `NAMED COLLECTION` on it; for `credit_reader` add both to
  `clickhouse/reader.xml` (this also lets that account, Metabase included, call AI functions with it):

  ```xml
  <query>GRANT AI FUNCTIONS ON *.*</query>
  <query>GRANT NAMED COLLECTION ON embedding_api</query>
  ```

## Tests

```bash
CLICKHOUSE_BINARY=/path/to/clickhouse uv run --project data_platform pytest tests/data_platform
```

The database tests start a temporary ClickHouse server (from `CLICKHOUSE_BINARY` or
`clickhouse` on `PATH`) and a temporary PostgreSQL server; without the binaries they are
skipped. Metric tests compare MetricFlow results with hand-written SQL.
