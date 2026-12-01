# Values printed after `terraform apply`. Copy them into your .env file.

output "s3_bucket" {
  description = "Name of the data lake bucket"
  value       = aws_s3_bucket.data_lake.bucket
}

output "glue_database" {
  description = "Glue Data Catalog database name"
  value       = aws_glue_catalog_database.dq.name
}

output "glue_crawler" {
  description = "Name of the crawler for curated/"
  value       = aws_glue_crawler.curated.name
}

output "athena_workgroup" {
  description = "Athena workgroup with the 100 MB scan limit"
  value       = aws_athena_workgroup.dq.name
}

output "glue_crawler_role_arn" {
  description = "IAM role used by the crawler"
  value       = aws_iam_role.glue_crawler.arn
}
