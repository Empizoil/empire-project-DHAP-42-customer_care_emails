## Overview

Airflow pipeline that reads a local CSV, validates it against schema contract,
transforms the data, and loads it as partitioned Parquet into MinIO

- **Dataset**: customer_care_emails (Hugging Face: rtwerra/customer_care_emails)
- **DAG**: 'csv_to_parquet_minio'
- **Pipeline**: CSV -> Validate (schema contract) -> Transform -> Parquet -> MinIO
- **Orchestration**: Apache Airflow
- **Storage**: MinIO
- **Environment**: Docker Compose

## Architecture

## Prerequisites

- Docker Desktop
- Docker Compose v2

## Configure environment

```bash
cp .env.example .env
# Edit .env: add Fernet key, set passwords
pyton -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

## Place the CSV

```bash
mkdir -p dags/extraction
cp /path/to/customer_care_emails.csv dags/extraction/sample.csv
```

## Create required folders

```bash
mkdir -p logs plugins
```

## Start the environment

```bash
docker compose up airflow-init
docker compose up -d
```

##  Verify

- Airflow: http://localhost:8080 (admin / admin)
- MinIO console: http://localhost:9001 (minioadmin / minioadmin123)


## Schema Contract

The DAG validates the CSV against `dags/schema_contract.yaml` before any data is written.
If any column is missing, mistyped, or violates a nullability rule, the DAG fails with a
clear error. See `schema_contract.yaml` for the full specification.

## Stopping the Environment

```bash
docker compose down          # stop containers (keep data)
docker compose down -v       # stop + delete volumes (fresh start)
```
```