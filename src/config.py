"""Settings shared by every script. Values come from the .env file."""

import os
from pathlib import Path

import boto3
from dotenv import load_dotenv

# Project root folder = one level above src/
PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

# AWS settings (no keys here: boto3 reads them from the AWS CLI profile)
AWS_PROFILE = os.getenv("AWS_PROFILE", "default")
AWS_REGION = os.getenv("AWS_REGION", "ap-south-1")
S3_BUCKET = os.getenv("S3_BUCKET")
GLUE_DATABASE = os.getenv("GLUE_DATABASE", "nyc_taxi_dq")
GLUE_CRAWLER = os.getenv("GLUE_CRAWLER", "nyc-taxi-dq-curated-crawler")
ATHENA_WORKGROUP = os.getenv("ATHENA_WORKGROUP", "nyc-taxi-dq-workgroup")

# Local PostgreSQL (in Docker) that stores the run history
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_DB = os.getenv("POSTGRES_DB")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5434")

# Dataset settings
DATASET = "green_tripdata"
TLC_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
DATA_DIR = PROJECT_ROOT / "data"

# These columns are added by our pipeline, they are not part of the source data
METADATA_COLUMNS = ["run_id", "source_file", "ingested_at"]


# Create a boto3 session from the AWS CLI profile, so every script uses the same login
def get_boto3_session():
    return boto3.Session(profile_name=AWS_PROFILE, region_name=AWS_REGION)
