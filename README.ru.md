# bank-lakehouse

[![ci](https://github.com/ikodxd67/bank-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/ikodxd67/bank-lakehouse/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

[English](README.md) · **Русский**

Хранилище для процессинга банковских карт на стеке, который чаще всего
встречается в банковских вакансиях: Hadoop (HDFS, YARN), Hive, Spark на YARN
(PySpark и Scala), Iceberg, Greenplum и dbt. Изменения из OLTP-базы забираются
через CDC (Debezium), а не по водяному знаку, поэтому хранилище видит и
удаления.

> **Про данные.** Всё **сгенерировано** (`bank generate` и симулятор вставок,
> изменений и удалений): 200 тыс. клиентов, 260 тыс. карт, **55,6 млн
> операций** за 21 месяц. Настоящих банковских данных здесь нет.

## Главное

- **Почасовой цикл от CDC до сверки: 12,5 мин → 6 мин** после перевода витрин
  на инкремент: пересчитываются только затронутые дни и месяцы.
- **MERGE в Iceberg на 55,7 млн строк: 36,2 с → 7,1 с** за счёт отсечения
  партиций в условии соединения.
- **Перекос в соединении** (четверть операций у одного ТСП): отношение самой
  долгой задачи к медиане упало с 9,2 до 1,7 с AQE или солью; broadcast
  сократил время приложения на 25 %.
- **Параллельная загрузка в Greenplum через PXF:** сегменты читают Parquet из
  HDFS сами, 55,6 млн строк за 200 с.
- **CI на настоящих движках:** сборка Scala, MERGE на настоящем Iceberg в
  образе кластера, DAG-и в образе Airflow, dbt на настоящем Greengage в два
  прохода.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/hourly_cycle_dark.png">
  <img alt="Почасовой цикл по шагам: витрины целиком и инкрементом" src="docs/img/hourly_cycle_light.png">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/img/before_after_dark.png">
  <img alt="MERGE в Iceberg, перекос и broadcast до и после" src="docs/img/before_after_light.png">
</picture>

Скриншоты работающего стенда (Airflow, YARN, Spark UI, HDFS, Greenplum) —
[docs/screenshots.md](docs/screenshots.md). Два из них:

| Airflow: запуски почасового DAG | Spark UI: стадия с перекосом |
|---|---|
| ![Airflow](docs/img/airflow_dag_runs.png) | ![Перекос](docs/img/spark_skew_stage.png) |

## Архитектура

```mermaid
flowchart LR
    SRC[(core<br/>PostgreSQL)] -->|Debezium| K[Kafka]
    K -->|Spark| RAW[raw<br/>Hive, Parquet в HDFS]
    SRC -.->|начальная выгрузка:<br/>Spark JDBC| ODS
    RAW --> ODS[ods<br/>Iceberg, MERGE по версии строки]
    ODS --> SC[Spark на Scala:<br/>факты с курсом на дату]
    SC -->|PXF| STG[Greenplum stg]
    STG -->|dbt| STAR[звезда, SCD2] --> MART[витрины]
```

Оркестрация — Airflow 3: Spark уходит на YARN в режиме `cluster`.

Подробнее: [дизайн](docs/design.md) · [решения и компромиссы](docs/decisions.md) ·
[замеры](docs/performance.md) · [runbook](docs/runbook.md) · [скриншоты стенда](docs/screenshots.md)

## Что внутри

| | |
|---|---|
| **Источник** | PostgreSQL с процессингом карт. Авторизации подтверждаются через сутки, неподтверждённые удаляются через 7 дней. Симулятор даёт поток вставок, изменений и удалений |
| **CDC** | Debezium 3.7 (`pgoutput`, `snapshot.mode=no_data`) → Kafka 4.2. История — параллельная JDBC-выгрузка Spark. Стык потока и выгрузки безопасен за счёт версии строки (`row_version`) |
| **Hadoop** | HDFS и YARN 3.5 с двумя очередями (`etl`, `adhoc`), Hive Metastore 3.1, HiveServer2, Spark History Server |
| **raw** | события CDC как есть в Hive-таблице Parquet с партициями `tbl/load_dt`; Structured Streaming с `availableNow` по расписанию; ежедневное сжатие мелких файлов |
| **ods** | Iceberg (merge-on-read) в HDFS, каталог — Hive Metastore. MERGE применяет событие, только если его версия больше текущей; удаление — флаг |
| **Spark на Scala** | выгрузка фактов: пять соединений, курс на дату с переносом на выходные, выбор стратегии против перекоса (AQE, соль, broadcast); тесты на ScalaTest |
| **Greenplum** | Greengage 7.5 (открытый форк Greenplum 7). Загрузка через **PXF**: сегменты читают Parquet из HDFS параллельно |
| **dbt** | dbt-postgres со своим макросом для Greenplum: `DISTRIBUTED BY`, колоночное хранение zstd, помесячные партиции. SCD2 по клиентам и картам по времени изменения в источнике, инкрементальный факт `delete+insert`, три инкрементальные витрины, тесты |
| **Качество** | сверка источника с хранилищем по дням (`bank reconcile`), тесты dbt, проверка непрерывности SCD2, отсутствие персональных данных в Greenplum |
| **Airflow 3** | почасовой цикл от CDC до сверки, ежедневное обслуживание (Iceberg, raw, VACUUM), ручная начальная загрузка. При повторе задачи Spark-приложение не отправляется заново |

## Замеры

Подробности и выводы — в [performance.md](docs/performance.md).

| | |
|---|---|
| Перекос соединения с ТСП (четверть операций у одного ТСП) | самая долгая задача / медиана: 9,2 без защиты, 1,7 с AQE или солью; broadcast: −25 % времени |
| MERGE в Iceberg на 55,7 млн строк | 36,2 с → 7,1 с за счёт отсечения партиций |
| Начальная выгрузка JDBC → Iceberg | 55,6 млн строк за 196 с |
| HDFS → Greenplum через PXF | 55,6 млн строк за 200 с |
| Почасовой цикл от CDC до сверки | 12,5 мин → 6 мин после перевода витрин на инкремент |
| Ключ распределения факта в Greenplum | по ключу соединения −16–18 % на запросе; ключ с перекосом (60/40 по сегментам) +14–16 % |

## Запуск

Нужен Docker с 8 ГБ памяти и **не меньше 40 ГБ свободного места** (источник
занимает 12 ГБ, HDFS и Greenplum ещё около 10), Python 3.12.

```bash
python -m venv .venv && .venv/Scripts/activate      # Linux/macOS: source .venv/bin/activate
pip install -e ".[dev,dbt]"
cp .env.example .env

docker compose up -d                                       # источник
bank migrate && bank generate                              # история, ~6 минут
docker compose --profile cdc --profile hadoop up -d        # Kafka, Debezium, HDFS, YARN, Metastore
bank cdc-register                                          # слот репликации — до выгрузки!
docker compose --profile gp --profile airflow up -d        # Greenplum, Airflow (http://localhost:8080)
```

Дальше в Airflow: `bank_initial_load` один раз, потом включить `bank_hourly`.
Как то же самое сделать руками и что делать, если что-то упало, — в
[runbook](docs/runbook.md).

Задача на Scala собирается так:

```bash
cd spark/scala && sbt package        # или в контейнере sbtscala/scala-sbt, см. runbook
```

Тесты:

```bash
pytest -m "not integration" --ignore=tests/spark    # юнит-тесты
```

Spark-тесты, тесты DAG-ов и dbt на Greengage запускаются в контейнерах — команды
в [.github/workflows/ci.yml](.github/workflows/ci.yml).

## Структура

```
sql/source/        схема источника и генератор истории (SQL)
src/bank_lakehouse генератор, симулятор, коннектор, загрузчик в Greenplum, сверка
spark/pyspark/     cdc_to_raw, raw_to_ods, initial_load, export_dims, maintenance
spark/scala/       выгрузка фактов на Scala (sbt, ScalaTest)
dbt/               звезда и витрины в Greenplum, макрос для Greenplum
dags/              DAG-и Airflow
docker/            образы: Hadoop+Spark, Hive, Kafka Connect, Airflow; конфиги
scripts/           сброс стенда, замеры
tests/             юнит, Spark (Iceberg), DAG-и, dbt на Greengage
```

## Чего здесь нет

Кластер одномашинный: одна DataNode с репликацией 1, одна NodeManager, Greenplum
с двумя сегментами без зеркал. Нет Kerberos и Ranger — права в HDFS выключены.
Нет Schema Registry: события в JSON, схема задана в коде. HiveServer2 3.1 не
читает Iceberg-таблицы ods (их читает Spark), причины — в
[decisions.md](docs/decisions.md).

## Лицензия

[MIT](LICENSE)
