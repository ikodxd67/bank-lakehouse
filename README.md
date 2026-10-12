# bank-lakehouse

[![ci](https://github.com/ikodxd67/bank-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/ikodxd67/bank-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**English** · [Русский](README.ru.md)

A card-processing data warehouse on the stack most common in banking job
postings: Hadoop (HDFS, YARN), Hive, Spark on YARN (PySpark and Scala),
Iceberg, Greenplum and dbt. Changes leave the OLTP database through CDC
(Debezium) rather than a watermark, so the warehouse also sees deletes.

> **About the data.** Everything is **generated** (`bank generate` plus a
> simulator of inserts, updates and deletes): 200k clients, 260k cards and
> **55.6M transactions** over 21 months. There is no real bank data here.

## Key results

- **Hourly cycle from CDC to reconciliation: 12.5 min → 6 min** after
  switching the marts to incremental rebuilds of only the affected days and
  months.
- **Iceberg MERGE on 55.7M rows: 36.2 s → 7.1 s** by adding partition pruning
  to the join condition.
- **Skewed join** (a quarter of all transactions at one merchant): longest
  task / median went from 9.2 to 1.7 with AQE or salting; broadcast cut the
  application time by 25 %.
- **Parallel load into Greenplum through PXF:** segments read Parquet from
  HDFS directly, 55.6M rows in 200 s.
- **CI runs on real engines:** Scala build, MERGE on real Iceberg in the
  cluster image, DAGs in the Airflow image, dbt on real Greengage in two
  passes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/hourly_cycle_dark.png">
  <img alt="Hourly cycle per step: marts rebuilt in full vs incremental" src="docs/img/hourly_cycle_light.png">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/before_after_dark.png">
  <img alt="Iceberg MERGE, skewed join and broadcast join before and after" src="docs/img/before_after_light.png">
</picture>

Screenshots of the running stand (Airflow, YARN, Spark UI, HDFS, Greenplum) —
[docs/screenshots.md](docs/screenshots.md). Two of them:

| Airflow: hourly DAG runs | Spark UI: the skewed join stage |
|---|---|
| ![Airflow](docs/img/airflow_dag_runs.png) | ![Skewed stage](docs/img/spark_skew_stage.png) |

## Architecture

```mermaid
flowchart LR
    SRC[(core<br/>PostgreSQL)] -->|Debezium| K[Kafka]
    K -->|Spark| RAW[raw<br/>Hive, Parquet in HDFS]
    SRC -.->|initial load:<br/>Spark JDBC| ODS
    RAW --> ODS[ods<br/>Iceberg, MERGE by row version]
    ODS --> SC[Spark on Scala:<br/>facts with FX rate on date]
    SC -->|PXF| STG[Greenplum stg]
    STG -->|dbt| STAR[star schema, SCD2] --> MART[marts]
```

Orchestration is Airflow 3; Spark is submitted to YARN in `cluster` mode.

More: [design](docs/design.md) · [decisions and trade-offs](docs/decisions.md) ·
[measurements](docs/performance.md) · [runbook](docs/runbook.md) ·
[screenshots](docs/screenshots.md) (docs are in Russian)

## What's inside

| | |
|---|---|
| **Source** | PostgreSQL with card processing. Authorizations are confirmed a day later; unconfirmed ones are deleted after 7 days. A simulator produces a stream of inserts, updates and deletes |
| **CDC** | Debezium 3.7 (`pgoutput`, `snapshot.mode=no_data`) → Kafka 4.2. History comes from a parallel Spark JDBC export. The seam between stream and export is safe thanks to a row version (`row_version`) |
| **Hadoop** | HDFS and YARN 3.5 with two queues (`etl`, `adhoc`), Hive Metastore 3.1, HiveServer2, Spark History Server |
| **raw** | CDC events as is in a Parquet Hive table partitioned by `tbl/load_dt`; Structured Streaming with `availableNow` on a schedule; daily compaction of small files |
| **ods** | Iceberg (merge-on-read) in HDFS, Hive Metastore as catalog. MERGE applies an event only if its version is newer than the current one; deletes become a flag |
| **Spark on Scala** | fact export: five joins, FX rate on date with weekend carry-over, a choice of skew strategy (AQE, salting, broadcast); ScalaTest tests |
| **Greenplum** | Greengage 7.5 (open fork of Greenplum 7). Load through **PXF**: segments read Parquet from HDFS in parallel |
| **dbt** | dbt-postgres with a custom macro for Greenplum: `DISTRIBUTED BY`, columnar zstd storage, monthly partitions. SCD2 on clients and cards by source change time, incremental `delete+insert` fact, three incremental marts, tests |
| **Quality** | per-day reconciliation of source vs warehouse (`bank reconcile`), dbt tests, an SCD2 continuity check, no personal data in Greenplum |
| **Airflow 3** | hourly cycle from CDC to reconciliation, daily maintenance (Iceberg, raw, VACUUM), manual initial load. A retried task does not resubmit the Spark application |

## Measurements

Details and conclusions — [performance.md](docs/performance.md).

| | |
|---|---|
| Skewed join with merchants (a quarter of transactions at one merchant) | longest task / median: 9.2 unprotected, 1.7 with AQE or salting; broadcast −25 % time |
| Iceberg MERGE on 55.7M rows | 36.2 s → 7.1 s with partition pruning |
| Initial JDBC → Iceberg export | 55.6M rows in 196 s |
| HDFS → Greenplum through PXF | 55.6M rows in 200 s |
| Hourly cycle from CDC to reconciliation | 12.5 min → 6 min after incremental marts |
| Greenplum fact distribution key | by the join key −16–18 % on the query; a skewed key (60/40 across segments) +14–16 % |

## Running it

Docker with 8 GB of memory and **at least 40 GB of free disk** (the source
takes 12 GB, HDFS and Greenplum about 10 more), Python 3.12.

```bash
python -m venv .venv && .venv/Scripts/activate      # Linux/macOS: source .venv/bin/activate
pip install -e ".[dev,dbt]"
cp .env.example .env

docker compose up -d                                       # source
bank migrate && bank generate                              # history, ~6 minutes
docker compose --profile cdc --profile hadoop up -d        # Kafka, Debezium, HDFS, YARN, Metastore
bank cdc-register                                          # replication slot — before the export!
docker compose --profile gp --profile airflow up -d        # Greenplum, Airflow (http://localhost:8080)
```

Then in Airflow: run `bank_initial_load` once, then enable `bank_hourly`. The
same steps by hand, and what to do when something fails, are in the
[runbook](docs/runbook.md).

The Scala job builds with:

```bash
cd spark/scala && sbt package        # or in the sbtscala/scala-sbt container, see runbook
```

Tests:

```bash
pytest -m "not integration" --ignore=tests/spark    # unit tests
```

Spark tests, DAG tests and dbt on Greengage run in containers — commands are
in [.github/workflows/ci.yml](.github/workflows/ci.yml).

## Layout

```
sql/source/        source schema and history generator (SQL)
src/bank_lakehouse generator, simulator, connector, Greenplum loader, reconciliation
spark/pyspark/     cdc_to_raw, raw_to_ods, initial_load, export_dims, maintenance
spark/scala/       fact export in Scala (sbt, ScalaTest)
dbt/               star schema and marts in Greenplum, Greenplum macro
dags/              Airflow DAGs
docker/            images: Hadoop+Spark, Hive, Kafka Connect, Airflow; configs
scripts/           stand reset, benchmarks
tests/             unit, Spark (Iceberg), DAGs, dbt on Greengage
```

## What is not here

The cluster is a single machine: one DataNode with replication 1, one
NodeManager, Greenplum with two segments and no mirrors. No Kerberos or
Ranger — HDFS permissions are off. No Schema Registry: events are JSON, the
schema lives in code. HiveServer2 3.1 cannot read the Iceberg tables in ods
(Spark reads them); reasons are in [decisions.md](docs/decisions.md).

## License

[MIT](LICENSE)
