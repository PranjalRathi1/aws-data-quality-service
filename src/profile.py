"""Phase 3: profile one month of curated data and run data quality rules.

Profile = facts about the data: schema, row count, null rates, duplicates, numeric stats.
Rules   = checks that should always be true; we count how many rows FAIL each rule.
Run it like:  python -m src.profile 2024 6
"""

import io
import sys

import pandas as pd

from src import config
from src.ingest import partition_prefix

# Numeric columns we compute min / max / mean / median for
KEY_NUMERIC_COLUMNS = ["trip_distance", "fare_amount", "tip_amount", "total_amount", "passenger_count"]

# A NYC green taxi trip longer than this is not realistic (likely a meter/GPS error)
MAX_TRIP_MILES = 200


# Read one month of curated Parquet from S3 into a DataFrame (pyarrow types, same as ingest)
def read_curated(year, month):
    s3 = config.get_boto3_session().client("s3")
    key = partition_prefix("curated", year, month) + "data.parquet"
    try:
        body = s3.get_object(Bucket=config.S3_BUCKET, Key=key)["Body"].read()
    except s3.exceptions.NoSuchKey:
        raise RuntimeError(f"No curated data for {year}-{month:02d}. Run ingest first.")
    return pd.read_parquet(io.BytesIO(body), dtype_backend="pyarrow")


# Drop the columns our pipeline added, so we only profile the real source data
def source_columns_only(df):
    return df.drop(columns=[c for c in config.METADATA_COLUMNS if c in df.columns])


# Schema = column name -> data type, e.g. {"fare_amount": "double"}.
# We remove the "[pyarrow]" suffix so the type names are short and readable.
def get_schema(df):
    return {col: str(dtype).replace("[pyarrow]", "") for col, dtype in df.dtypes.items()}


# Turn a pandas value into a plain Python float, or None if it is missing (for JSON / SQL)
def to_float(value):
    if pd.isna(value):
        return None
    return float(value)


# min / max / mean / median for one numeric column (nulls are ignored by pandas)
def numeric_stats(series):
    return {
        "min_value": to_float(series.min()),
        "max_value": to_float(series.max()),
        "mean_value": to_float(series.mean()),
        "median_value": to_float(series.median()),
    }


# One profile row per column: type, null count and null rate (+ stats for key numeric columns)
def profile_columns(df):
    schema = get_schema(df)
    total = len(df)
    results = []
    for col in df.columns:
        null_count = int(df[col].isna().sum())
        row = {
            "column_name": col,
            "data_type": schema[col],
            "null_count": null_count,
            "null_rate": round(null_count / total, 6) if total > 0 else 0.0,
        }
        if col in KEY_NUMERIC_COLUMNS:
            row.update(numeric_stats(df[col]))
        results.append(row)
    return results


# Each rule returns True for rows that FAIL. Null values do not fail a rule
# (missing values are already measured by the null rate), hence fillna(False).
def rule_masks(df):
    pickup = df["lpep_pickup_datetime"]
    dropoff = df["lpep_dropoff_datetime"]
    return {
        "trip_distance_not_negative": (df["trip_distance"] < 0).fillna(False),
        "trip_distance_at_most_200_miles": (df["trip_distance"] > MAX_TRIP_MILES).fillna(False),
        "fare_amount_not_negative": (df["fare_amount"] < 0).fillna(False),
        "passenger_count_between_0_and_9": ((df["passenger_count"] < 0) | (df["passenger_count"] > 9)).fillna(False),
        "dropoff_after_pickup": (dropoff <= pickup).fillna(False),
    }


# Count failed rows per rule and the failure rate
def check_rules(df):
    total = len(df)
    results = []
    for rule_name, failed_mask in rule_masks(df).items():
        failed = int(failed_mask.sum())
        results.append({
            "rule_name": rule_name,
            "failed_rows": failed,
            "failed_rate": round(failed / total, 6) if total > 0 else 0.0,
        })
    return results


# Build the full profile for one DataFrame. Pure function: no AWS, easy to unit test.
def profile_dataframe(df):
    data = source_columns_only(df)
    return {
        "row_count": len(data),
        "column_count": len(data.columns),
        "duplicate_rows": int(data.duplicated().sum()),
        "schema": get_schema(data),
        "columns": profile_columns(data),
        "rules": check_rules(data),
    }


# Read a month from S3 and profile it
def run_profile(year, month):
    df = read_curated(year, month)
    profile = profile_dataframe(df)
    profile["run_id"] = str(df["run_id"].iloc[0])
    return profile


# Print a short human-readable report
def print_report(profile):
    print(f"Run {profile['run_id']}: {profile['row_count']} rows, "
          f"{profile['column_count']} columns, {profile['duplicate_rows']} duplicate rows")
    for col in profile["columns"]:
        stats = ""
        if "mean_value" in col:
            stats = f" min={col['min_value']} max={col['max_value']} mean={col['mean_value']:.2f} median={col['median_value']}"
        print(f"  {col['column_name']:<24} {col['data_type']:<16} nulls={col['null_rate']:.2%}{stats}")
    for rule in profile["rules"]:
        print(f"  RULE {rule['rule_name']:<34} failed={rule['failed_rows']} ({rule['failed_rate']:.3%})")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python -m src.profile <year> <month>")
        sys.exit(1)
    try:
        print_report(run_profile(int(sys.argv[1]), int(sys.argv[2])))
    except Exception as error:
        print(f"Profiling failed: {error}")
        sys.exit(1)
