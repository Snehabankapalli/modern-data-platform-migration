# Modern Data Platform Migration

I use this order pipeline to explore how to move a batch workload while keeping the old reports available. My first check is the extraction boundary. A missing customer or a repeated order can change a report even when the job succeeds.

![Proposed migration architecture](architecture/architecture.svg)

## What runs locally

In a Python 3.11 virtual environment at the repository root:

~~~sh
python -m pip install 'pandas>=2.1,<2.3' 'SQLAlchemy>=2,<2.1' PyYAML pytest
python -m pytest tests -q
python scripts/sample_ingestion.py --help
~~~

[The tests](tests/test_ingestion.py) use SQLite for extraction and synthetic rows for validation. They check ordering, the watermark boundary, a missing required column and unsupported write modes. The PostgreSQL sink and Airflow scheduler need separate integration tests.

## Design decisions

[The extractor](scripts/sample_ingestion.py) reads rows strictly newer than the last watermark. [Source rules](data_quality/validation_rules.yml) reject nulls. A missing required column stops the batch. The landing zone accepts append only. A per-batch overwrite could erase earlier batches and an append cannot provide merge semantics.

Batch writes and the watermark commit separately. Replaying after a crash may duplicate records, and late records at the cutoff may be missed. I would add a stable change sequence, persist rejected records and test recovery before switching readers.

[The dbt project](dbt) stages customers, orders and line items. The customer dimension counts orders across currencies without adding unlike amounts. For a syntax check with dbt-postgres installed, copy the example profile to a temporary directory and run:

~~~sh
profile_dir=$(mktemp -d)
cp dbt/profiles.example.yml "$profile_dir/profiles.yml"
WAREHOUSE_PASSWORD=parse-only WAREHOUSE_DB=analytics dbt parse --project-dir dbt --profiles-dir "$profile_dir"
~~~

Parsing checks the model graph. Validating actual report totals requires a populated warehouse.

[Migration plan](docs/migration_strategy.md) · [Contracts](docs/data_contracts.md) · [Runbook](docs/runbook.md) · [Airflow DAG](airflow/dags/legacy_to_modern_pipeline.py)

## Related Portfolio Systems

- [Real-Time Fintech Data Platform](https://github.com/Snehabankapalli/real-time-fintech-pipeline-kafka-spark-snowflake) — streaming counterpart to this batch migration pattern
- [Data Engineering Observability Platform](https://github.com/Snehabankapalli/data-engineering-observability-platform) — monitoring layer that sits on top of platforms like this
- [Healthcare Data Lake](https://github.com/Snehabankapalli/hipaa-data-lake-aws) — regulated variant of this migration pattern for healthcare data
- [GenAI Data Engineering Portfolio](https://github.com/Snehabankapalli/genai-de-portfolio) — AI layer for intelligent pipeline management
