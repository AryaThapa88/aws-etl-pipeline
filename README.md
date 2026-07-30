# AWS ETL Pipeline — PySpark · S3 Data Lake · Airflow · Great Expectations

A production-grade, cloud-native ETL framework that ingests raw data from multiple sources, transforms it with PySpark, validates data quality with Great Expectations, and orchestrates the full workflow with Apache Airflow. Implements a three-zone S3 data lake (raw → processed → curated).

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python)
![PySpark](https://img.shields.io/badge/PySpark-3.5-orange?logo=apache-spark)
![Airflow](https://img.shields.io/badge/Airflow-2.8-red?logo=apache-airflow)
![AWS](https://img.shields.io/badge/AWS-S3%20%7C%20Glue%20%7C%20CloudWatch-yellow?logo=amazon-aws)
![CI](https://github.com/yourusername/aws-etl-pipeline/actions/workflows/ci.yml/badge.svg)

---

## Architecture

```
┌─────────────────┐    ┌──────────────────────────────────────────────┐    ┌──────────────┐
│  Data Sources   │    │              S3 Data Lake                    │    │  Consumers   │
│                 │    │  ┌──────────┐  ┌───────────┐  ┌──────────┐  │    │              │
│  • RDBMS        │───▶│  │  Raw     │─▶│ Processed │─▶│ Curated  │  │───▶│  Redshift    │
│  • REST APIs    │    │  │  Zone    │  │  Zone     │  │  Zone    │  │    │  Athena      │
│  • Kafka        │    │  └──────────┘  └───────────┘  └──────────┘  │    │  QuickSight  │
│  • Files (CSV)  │    └──────────────────────────────────────────────┘    └──────────────┘
└─────────────────┘              │             │
                          Data Quality    Airflow DAG
                         (Gt. Expects.)  Orchestration
```

## Features

- **Multi-source ingestion**: REST APIs, JDBC (Postgres/MySQL), CSV/Parquet, Kafka topics
- **PySpark transformations**: Deduplication, SCD Type 2, joins, aggregations, schema enforcement
- **Data quality gates**: Great Expectations suites block pipeline promotion on failures
- **Idempotent runs**: Partition-aware writes ensure re-runs don't corrupt data
- **Full observability**: Structured JSON logging → CloudWatch → custom Airflow metrics
- **CI/CD**: GitHub Actions runs unit tests, linting (ruff), and type checks (mypy) on every PR

## Project Structure

```
aws-etl-pipeline/
├── src/
│   ├── etl/
│   │   ├── ingestors/          # Source-specific ingestion logic
│   │   │   ├── api_ingestor.py
│   │   │   ├── jdbc_ingestor.py
│   │   │   └── kafka_ingestor.py
│   │   ├── transformers/       # PySpark transformation jobs
│   │   │   ├── orders_transformer.py
│   │   │   └── customers_transformer.py
│   │   └── loaders/            # Zone-to-zone S3 writers
│   │       └── s3_loader.py
│   ├── quality/
│   │   ├── expectations/       # Great Expectations suites (JSON)
│   │   └── validator.py        # Quality gate runner
│   └── utils/
│       ├── spark_session.py    # Configurable SparkSession factory
│       ├── aws_utils.py        # Boto3 helpers (S3, Glue, SSM)
│       └── logger.py           # Structured JSON logger
├── dags/
│   └── etl_pipeline_dag.py     # Airflow DAG definition
├── tests/
│   ├── unit/
│   └── integration/
├── config/
│   └── pipeline_config.yaml    # Environment-aware config
├── .github/workflows/
│   └── ci.yml
├── requirements.txt
└── pyproject.toml
```

## Quick Start

### Prerequisites
- Python 3.11+
- Java 11+ (for PySpark)
- Docker (for local Airflow)
- AWS CLI configured

### Installation

```bash
git clone https://github.com/yourusername/aws-etl-pipeline.git
cd aws-etl-pipeline
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### Configuration

```bash
cp config/pipeline_config.yaml config/pipeline_config.local.yaml
# Edit with your S3 bucket names, DB connections, etc.
export PIPELINE_ENV=local
export AWS_PROFILE=your-profile
```

### Run a transformation job locally

```bash
python -m src.etl.transformers.orders_transformer \
  --env local \
  --date 2024-01-15
```

### Run tests

```bash
pytest tests/ -v --cov=src --cov-report=term-missing
```

### Start Airflow locally

```bash
docker compose up -d
# Open http://localhost:8080 (admin / admin)
```

## Pipeline Config

```yaml
# config/pipeline_config.yaml
environments:
  dev:
    s3:
      raw_bucket: "my-datalake-dev-raw"
      processed_bucket: "my-datalake-dev-processed"
      curated_bucket: "my-datalake-dev-curated"
    spark:
      master: "local[*]"
      executor_memory: "4g"
  prod:
    s3:
      raw_bucket: "my-datalake-prod-raw"
      processed_bucket: "my-datalake-prod-processed"
      curated_bucket: "my-datalake-prod-curated"
    spark:
      master: "yarn"
      executor_memory: "16g"
      num_executors: 20
```

## Data Quality

Quality suites live in `src/quality/expectations/`. A failing suite halts pipeline promotion:

```
orders_raw_suite.json       → validates schema, nulls, value ranges on raw data
orders_processed_suite.json → validates business rules post-transformation
```

## License

MIT
