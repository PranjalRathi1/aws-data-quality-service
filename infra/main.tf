# Infrastructure for the Automated Data Quality & Profiling Service.
# Only free or pay-per-use services: S3, Glue (catalog + crawler), Athena, IAM, Budgets.
# Nothing here is billed per hour, so leaving it running costs (almost) nothing.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

# Use the AWS CLI profile so no access keys ever appear in this code
provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile
}

# Look up our own AWS account id (used to make the bucket name unique)
data "aws_caller_identity" "current" {}

locals {
  bucket_name = "${var.project_name}-${data.aws_caller_identity.current.account_id}"
}

# ---------------------------------------------------------------------------
# S3: the data lake (raw/, curated/, athena-results/)
# ---------------------------------------------------------------------------

# The S3 bucket that holds all our data; force_destroy lets `terraform destroy` empty it
resource "aws_s3_bucket" "data_lake" {
  bucket        = local.bucket_name
  force_destroy = true
}

# Keep old versions of files so an accidental overwrite can be undone
resource "aws_s3_bucket_versioning" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

# Block every kind of public access: this data should never be on the internet
resource "aws_s3_bucket_public_access_block" "data_lake" {
  bucket                  = aws_s3_bucket.data_lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Encrypt every file at rest with S3-managed keys (free)
resource "aws_s3_bucket_server_side_encryption_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Lifecycle rules: delete old files automatically so storage never grows forever
resource "aws_s3_bucket_lifecycle_configuration" "data_lake" {
  bucket = aws_s3_bucket.data_lake.id

  # Raw downloads are only a backup copy, so expire them after 30 days
  rule {
    id     = "expire-raw-after-30-days"
    status = "Enabled"
    filter {
      prefix = "raw/"
    }
    expiration {
      days = 30
    }
    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # Athena result CSVs are temporary, so expire them after 7 days
  rule {
    id     = "expire-athena-results-after-7-days"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 7
    }
    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }

  # Old versions of curated files (from re-runs) are removed after 7 days
  rule {
    id     = "expire-old-curated-versions"
    status = "Enabled"
    filter {
      prefix = "curated/"
    }
    noncurrent_version_expiration {
      noncurrent_days = 7
    }
  }

  depends_on = [aws_s3_bucket_versioning.data_lake]
}

# Empty "folder" markers so the three prefixes are visible in the S3 console
resource "aws_s3_object" "prefixes" {
  for_each = toset(["raw/", "curated/", "athena-results/"])
  bucket   = aws_s3_bucket.data_lake.id
  key      = each.value
  content  = ""
}

# ---------------------------------------------------------------------------
# Glue: the Data Catalog (table definitions) and a crawler that fills it
# ---------------------------------------------------------------------------

# A Glue database is just a named folder for table definitions (free under 1M objects)
resource "aws_glue_catalog_database" "dq" {
  name        = replace(var.project_name, "-", "_")
  description = "Tables for the NYC taxi data quality project"
}

# IAM role that the Glue crawler "puts on" while it runs
resource "aws_iam_role" "glue_crawler" {
  name = "${var.project_name}-glue-crawler-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# AWS-managed policy that lets the crawler write to the Glue catalog and CloudWatch logs
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue_crawler.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Least-privilege S3 access: the crawler may only READ the curated/ prefix of our bucket
resource "aws_iam_role_policy" "glue_read_curated" {
  name = "read-curated-only"
  role = aws_iam_role.glue_crawler.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Action    = ["s3:ListBucket"]
        Resource  = aws_s3_bucket.data_lake.arn
        Condition = { StringLike = { "s3:prefix" = ["curated/*"] } }
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.data_lake.arn}/curated/*"
      }
    ]
  })
}

# Crawler that reads curated/ Parquet files and creates/updates the table schema.
# No schedule: we start it by hand only when needed (it costs a few cents per run).
resource "aws_glue_crawler" "curated" {
  name          = "${var.project_name}-curated-crawler"
  role          = aws_iam_role.glue_crawler.arn
  database_name = aws_glue_catalog_database.dq.name

  s3_target {
    path = "s3://${aws_s3_bucket.data_lake.bucket}/curated/green_tripdata/"
  }

  # When the schema changes (e.g. a new column), update the table instead of failing
  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG"
  }

  # Partitions (year=/month=) take their columns from the main table
  configuration = jsonencode({
    Version = 1.0
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}

# ---------------------------------------------------------------------------
# Athena: serverless SQL on S3, with a hard cap on bytes scanned per query
# ---------------------------------------------------------------------------

# Workgroup with a 100 MB scan limit; queries that would scan more are cancelled
resource "aws_athena_workgroup" "dq" {
  name          = "${var.project_name}-workgroup"
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    bytes_scanned_cutoff_per_query     = var.athena_bytes_limit

    result_configuration {
      output_location = "s3://${aws_s3_bucket.data_lake.bucket}/athena-results/"
    }
  }
}

# ---------------------------------------------------------------------------
# Budgets: an email alarm if this account spends more than USD 1 in a month
# ---------------------------------------------------------------------------

# Monthly cost budget. include_credit = false so credits do not hide real usage.
resource "aws_budgets_budget" "monthly" {
  name         = "${var.project_name}-monthly-budget"
  budget_type  = "COST"
  limit_amount = var.budget_limit_usd
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_types {
    include_credit = false
    include_refund = false
  }

  # Email when actual spend passes 50% of the budget (USD 0.50)
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 50
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }

  # Email when actual spend passes 100% of the budget (USD 1.00)
  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}
