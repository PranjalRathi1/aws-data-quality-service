"""Phase 2: ingest one month of NYC Green Taxi data into the S3 data lake.

Steps: download -> validate -> clean -> add metadata -> upload raw -> write curated.
Run it like:  python -m src.ingest 2024 6
"""

import io
import sys
from datetime import datetime, timezone

import pandas as pd
import requests

from src import config

# Columns every monthly file must have, otherwise we stop the run
REQUIRED_COLUMNS = [
    "lpep_pickup_datetime",
    "lpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "total_amount",
]


# Build the TLC file name for a month, e.g. green_tripdata_2024-06.parquet
def build_file_name(year, month):
    return f"{config.DATASET}_{year}-{month:02d}.parquet"


# Download the monthly file to data/raw/. Skip if we already have it (saves time on re-runs).
# We write to a .tmp file first and rename it at the end, so a crash never leaves half a file.
def download_month(year, month):
    file_name = build_file_name(year, month)
    local_path = config.DATA_DIR / "raw" / file_name
    if local_path.exists():
        print(f"Already downloaded: {local_path.name}")
        return local_path

    local_path.parent.mkdir(parents=True, exist_ok=True)
    url = f"{config.TLC_BASE_URL}/{file_name}"
    print(f"Downloading {url}")
    response = requests.get(url, timeout=120)
    if response.status_code != 200:
        raise RuntimeError(f"Download failed for {file_name}: HTTP {response.status_code}")

    tmp_path = local_path.with_suffix(".tmp")
    tmp_path.write_bytes(response.content)
    tmp_path.rename(local_path)
    return local_path


# Basic checks on the raw file before we trust it. Raise an error with a clear message if bad.
def validate_raw(df, file_name):
    if len(df) == 0:
        raise ValueError(f"{file_name} has no rows")

    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"{file_name} is missing required columns: {missing}")

    if not pd.api.types.is_datetime64_any_dtype(df["lpep_pickup_datetime"]):
        raise ValueError(f"{file_name}: lpep_pickup_datetime is not a timestamp column")

    print(f"Validation passed: {len(df)} rows, {len(df.columns)} columns")


# Light cleaning: lowercase column names (Glue/Athena use lowercase) and drop rows whose
# pickup is outside this month (they would land in the wrong partition).
# We do NOT remove bad values like negative fares: measuring them is the job of profiling.
def clean_data(df, year, month):
    df = df.rename(columns=str.lower)
    pickup = df["lpep_pickup_datetime"]
    in_month = (pickup.dt.year == year) & (pickup.dt.month == month)
    dropped = int((~in_month).sum())
    df = df[in_month].reset_index(drop=True)
    print(f"Cleaning: dropped {dropped} rows with pickup outside {year}-{month:02d}")
    return df, dropped


# Add lineage columns so every curated row can be traced back to its run and source file
def add_metadata(df, run_id, source_file):
    df = df.copy()
    df["run_id"] = run_id
    df["source_file"] = source_file
    df["ingested_at"] = datetime.now(timezone.utc).replace(tzinfo=None)
    return df


# S3 "folder" for one month, using Hive-style partitions: year=2024/month=06/
def partition_prefix(layer, year, month):
    return f"{layer}/{config.DATASET}/year={year}/month={month:02d}/"


# Upload the untouched source file to raw/ (our backup copy of exactly what we received)
def upload_raw(s3, local_path, year, month):
    key = partition_prefix("raw", year, month) + local_path.name
    s3.upload_file(str(local_path), config.S3_BUCKET, key)
    print(f"Uploaded raw file to s3://{config.S3_BUCKET}/{key}")
    return key


# Write the cleaned data to curated/ as Parquet.
# Idempotent: we first delete everything in this month's partition, then write one file
# with a fixed name. Re-running the same month replaces the data instead of duplicating it.
def write_curated(s3, df, year, month):
    prefix = partition_prefix("curated", year, month)
    existing = s3.list_objects_v2(Bucket=config.S3_BUCKET, Prefix=prefix)
    for obj in existing.get("Contents", []):
        s3.delete_object(Bucket=config.S3_BUCKET, Key=obj["Key"])
        print(f"Removed old curated file {obj['Key']}")

    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    key = prefix + "data.parquet"
    s3.put_object(Bucket=config.S3_BUCKET, Key=key, Body=buffer.getvalue())
    print(f"Wrote {len(df)} rows to s3://{config.S3_BUCKET}/{key}")
    return key


# Run the full ingestion for one month and return a summary dict (used by later phases)
def run_ingestion(year, month):
    run_id = f"{year}-{month:02d}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}"
    print(f"=== Ingestion run {run_id} ===")

    local_path = download_month(year, month)
    # dtype_backend="pyarrow" keeps the exact source types. Without it, pandas turns
    # integer columns that contain nulls into floats (int64 -> double).
    raw_df = pd.read_parquet(local_path, dtype_backend="pyarrow")
    validate_raw(raw_df, local_path.name)

    clean_df, dropped = clean_data(raw_df, year, month)
    curated_df = add_metadata(clean_df, run_id, local_path.name)

    s3 = config.get_boto3_session().client("s3")
    raw_key = upload_raw(s3, local_path, year, month)
    curated_key = write_curated(s3, curated_df, year, month)

    return {
        "run_id": run_id,
        "year": year,
        "month": month,
        "source_file": local_path.name,
        "raw_rows": len(raw_df),
        "dropped_rows": dropped,
        "curated_rows": len(curated_df),
        "raw_key": raw_key,
        "curated_key": curated_key,
    }


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python -m src.ingest <year> <month>   e.g. python -m src.ingest 2024 6")
        sys.exit(1)
    try:
        summary = run_ingestion(int(sys.argv[1]), int(sys.argv[2]))
        print("Summary:", summary)
    except Exception as error:
        print(f"Ingestion failed: {error}")
        sys.exit(1)
