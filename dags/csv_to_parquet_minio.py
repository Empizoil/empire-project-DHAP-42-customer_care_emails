import os
import io
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import yaml
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import boto3
from botocore.client import Config

from airflow import DAG
from airflow.operators.python import PythonOperator

# -- Logging --
log = logging.getLogger(__name__)

# -- Paths & Configurations (resolved at task runtine, not at import time) --
DAG_DIR        = Path("/opt/airflow/dags")
CSV_PATH       = DAG_DIR / "extraction" / "customer_care_emails.csv"
CONTRACT_PATH  = DAG_DIR / "schema_contract.yaml"

# MinIO connection - read from environment variables at runtime
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS   = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET   = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
MINIO_BUCKET   = os.getenv("MINIO_BUCKET", "customer-care-bucket")
DATASET_PREFIX = "customer_care_emails"   # folder inside the bucket

# -- Partition column - change this to match your dataset --
PARTITION_COL = "partition_date"

# -- Default DAG args --
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'email_on_failure': False,
}


# ------------------------------------------------------------------------------------
# TASK 1: Read CSV
# ------------------------------------------------------------------------------------
def read_csv(**context):
    """
    Loads the CSV file into a Pandas DataFrame and pushes it to XCom for downstream tasks.
    """
 
    log.info("Reading CSV file from: %s", {CSV_PATH})
    
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"CSV file not found at {CSV_PATH}")

    # Read everything as string first to avoid pandas guessing types incorrectly.
    # Type casting happens in the transform step.
    
    df = pd.read_csv(CSV_PATH)

    # Remove the Unnamed column
    df = df.drop(columns=["Unnamed: 0"], errors="ignore")

    row_count = len(df)
    column_count = len(df.columns)
    log.info(f"CSV file read successfully with {row_count} rows and {column_count} columns.")
    
    
    # Push DataFrame as JSON via XCom
    context['ti'].xcom_push(key='raw_df_json', value=df.to_json(orient="records"))
    log.info("Raw DataFrame pushed to XCom as JSON.")



# ------------------------------------------------------------------------------------
# TASK 2: Validate Against Schema Contract
# ------------------------------------------------------------------------------------
def validate_contract(**context):
    """
    Load schema_contract.yaml and validate the DataFrame against it.
    
    Checks:
    - All required columns exist in the DataFrame
    - No expected (extra) columns are present
    - Non-nullable columns do not contain null values
    
    Raises ValueError on any violation -> Airflow marks task Failed.
    This is intentional: bad data must never reach MinIO.
    """
    import json

    log.info("Loading schema contract from: %s", CONTRACT_PATH)

    # Load the schema contract
    with open(CONTRACT_PATH, 'r') as f:
        contract = yaml.safe_load(f)

    # Pull DataFrame from XCom
    raw_json = context['ti'].xcom_pull(key='raw_df_json', task_ids='read_csv')
    df = pd.read_json(raw_json, orient="records", dtype=str)

    contract_columns = [col["name"] for col in contract["columns"]]
    df_columns = list(df.columns)

    violations = []

    # Check 1:  missing columns
    missing_cols = [col for col in contract_columns if col not in df_columns]
    if missing_cols:
        violations.append(f"Missing columns: {missing_cols}")

    # Check 2: Required columns present 
    extra_cols = [col for col in df_columns if col not in contract_columns]
    if extra_cols:
        violations.append(f"Unexpected columns: {extra_cols}")

    # Check 3: Nullability check
    for col_spec in contract["columns"]:
        col_name = col_spec["name"]
        nullable = col_spec.get("nullable", True)

        if col_name not in df_columns:
            continue # Already captured in Check 1

        if not nullable:
            null_count = df[col_name].isnull().sum()
            # Also treat empty strings as null for string columns
            if df[col_name].dtype == object:
                null_count += (df[col_name] == "").sum()

            if null_count > 0:
                violations.append(f"Column '{col_name}' is non-nullable but has {null_count} null/empty values.")

    # Verdict
    if violations:
        for v in violations:
            log.error("CONTRACT VIOLATION: %s", v)
        raise ValueError(
            f"Schema contract validation Failed with {len(violations)} violation(s):\n"
            + "\n".join(violations)   
        )
    log.info("Schema contract validation PASSED. %d columns validated.", len(contract_columns))


# --------------------------------------------------------------------
# TASK 3: Transform 
# --------------------------------------------------------------------
def transform_data(**context):
    """
    Clean and prepare the DataFrame for partitioned Parquet output.

    Transformations:
    - Strip whitespace from string columns
    - Parse and validate timestamp
    - Derive partition_date from timestamp
    - Drop fully duplicate rows
    - Add ingestion timestamp
    - Cast numeric columns to appropriate types

    Pushes the clean DataFrame to XCom.
    """
    raw_json = context['ti'].xcom_pull(
        key='raw_df_json',
        task_ids='read_csv'
    )

    df = pd.read_json(raw_json, orient="records", dtype=str)

    log.info("Starting transform. Input shape: %s", df.shape)
    
    # ---------------------------------------------------------------------------------
    # 1. Strip whitespace from all string columns
    # ---------------------------------------------------------------------------------

    str_cols = df.select_dtypes(include="object").columns

    df[str_cols] = df[str_cols].apply(
        lambda col: col.str.strip())

    # ---------------------------------------------------------------------------------
    # 2. Parse timestamp
    # ---------------------------------------------------------------------------------

    if "timestamp" not in df.columns:
        raise ValueError(
            "Required column 'timestamp' is missing from input data."
        )

    df["timestamp"] = pd.to_datetime(
        df["timestamp"],
        format="mixed",
        errors="coerce",
        utc=True
    )
   
    
    invalid_timestamps = df["timestamp"].isna().sum()

    if invalid_timestamps > 0:
        
        raise ValueError(
            f"Found{invalid_timestamps} invalid timestamp values"
        )

    # ---------------------------------------------------------------------------------
    # 3. Create partition column
    # --------------------------------------------------------------------------------- 
    
    PARTITION_COL = "partition_date"

    df[PARTITION_COL] = (
        df["timestamp"]
        .dt.strftime("%Y-%m-%d")
    )

    # ---------------------------------------------------------------------------------
    # 4. Drop fully duplicate rows
    # ---------------------------------------------------------------------------------

    before = len(df)

    df = df.drop_duplicates()

    after = len(df)

    if before > after:
        log.info("Dropped %d duplicate rows.", before - after)

    # ---------------------------------------------------------------------------------
    # 5. Add Ingestion metadata
    # ---------------------------------------------------------------------------------
    df["_ingested_at"] = datetime.now(timezone.utc)

    # ---------------------------------------------------------------------------------
    # 6. Cast numeric columns (adjust column names to match dataset)
    # ---------------------------------------------------------------------------------
   
    numeric_columns = ["customer_satisfaction"]

    for column in numeric_columns:
        df[column] = pd.to_numeric(
            df[column],
            errors="coerce"
        )

    # ---------------------------------------------------------------------------------
    # 7. Validate partition column
    # ---------------------------------------------------------------------------------

    if df[PARTITION_COL].isna().any():
        raise ValueError(
            "Partition column contains NULL values."
        )

    log.info("Partition column value counts:\n%s", df[PARTITION_COL].value_counts().to_string())
    log.info("Transform complete. Output shape: %s", df.shape)

    # ---------------------------------------------------------------------------------
    # 8. Push clean Dataframe to XCom
    # ---------------------------------------------------------------------------------

    context["ti"].xcom_push(
        key="clean_df_json",
        value=df.to_json(
            orient="records",
            date_format="iso"
        )
    )

    log.info("Clean DataFrame pushed to XCom.")
    

# --------------------------------------------------------------------
# TASK 4: Write Partitioned Parquet to MinIO
# --------------------------------------------------------------------
def write_parquet_to_minio(**context):
    """
    Convert the clean DataFrame to Parquet (partitioned by PARTITION_COL)
    and upload each partition file to MinIO.
    
    Object key format in MinIO:
       customer_care_emails/{PARTITION_COL}={value}/part-0.parquet
    
    Example:
       customer_care_emails/category=billing/part-0.parquet
       customer_care_emails/category=shipping/part-0.parquet
       
    Uses boto3 with a custom endpoint_url pointing at MinIO
    """
    clean_json = context["ti"].xcom_pull(key="clean_df_json", task_ids="transform")
    df = pd.read_json(clean_json, orient="records")

    log.info(
        "Writing partitioned Parquet to MinIO. Bucket: %s | Prefix: %s | Partition: %s",
        MINIO_BUCKET, DATASET_PREFIX, PARTITION_COL
    )


    # -- Set up boto3 S3 client pointing at MinIO --
    s3_client = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS,
        aws_secret_access_key=MINIO_SECRET,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",  # MinIO ignores this, but boto3 requires it
    )

    # -- Write one Parquet file per partition value --
    partitions = df[PARTITION_COL].unique()

    log.info(
       "Partition values found: %s",
       list(partitions)
    )
    files_written = 0

    for partition_value in partitions:

        partition_df = df[
            df[PARTITION_COL] == partition_value
        ].copy()

        log.info(
            "Writing partition '%s' with %d rows.",
            partition_value,
            len(partition_df)
        )

        # Convert DataFrame to PyArrow table
        table = pa.Table.from_pandas(
            partition_df,
            preserve_index=False
        )

        # Write Parquet to memory
        buffer = io.BytesIO()

        pq.write_table(
        table,
        buffer,
        compression="snappy"
        )

        buffer.seek(0)

        # Build object key
        object_key = (
            f"{DATASET_PREFIX}/"
            f"{PARTITION_COL}={partition_value}/"
            f"part-0.parquet"
        )

        log.info(
            "Uploading object: s3://%s/%s",
            MINIO_BUCKET,
            object_key
        )

        # Upload to MinIO
        s3_client.put_object(
            Bucket=MINIO_BUCKET,
            Key=object_key,
            Body=buffer.getvalue(),
            ContentType="application/octet-stream",
        )

        files_written += 1

        log.info(
            "Successfully uploaded: s3://%s/%s",
            MINIO_BUCKET,
            object_key
        )

    log.info(
        "Write complete. %d partition files written "
        "to MinIO bucket '%s'.",
        files_written,
        MINIO_BUCKET
    )
   


# --------------------------------------------------------------------
# DAG DEFINITION
# --------------------------------------------------------------------
with DAG(
    dag_id="csv_to_parquet_minio",
    description="DHAP-42: Ingest CSV, validate schema contract, write partitioned Parquet to MinIO",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["dhap-42", "intern", "minio", "parquet"],
) as dag:

    t1_read = PythonOperator(
        task_id="read_csv",
        python_callable=read_csv,
    )

    t2_validate = PythonOperator(
        task_id="validate_contract",
        python_callable=validate_contract,
    )

    t3_transform = PythonOperator(
        task_id="transform",
        python_callable=transform_data,
    )

    t4_write = PythonOperator(
        task_id="write_parquet_to_minio",
        python_callable=write_parquet_to_minio,
    )

    # Dependency chain
    t1_read >> t2_validate >> t3_transform >> t4_write