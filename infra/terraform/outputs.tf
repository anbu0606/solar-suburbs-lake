output "lake_bucket" {
  value = module.lake.name
}

output "athena_results_bucket" {
  value = module.athena_results.name
}

output "glue_assets_bucket" {
  value = module.glue_assets.name
}

output "glue_job_name" {
  value = aws_glue_job.cleanse.name
}

output "glue_crawler_name" {
  value = aws_glue_crawler.raw.name
}

output "athena_workgroup" {
  value = aws_athena_workgroup.lake.name
}

output "sns_topic_arn" {
  value = aws_sns_topic.alerts.arn
}

# Paste into airflow/.env (or set in PowerShell) so scripts, dbt and Airflow agree.
output "env_file" {
  value = <<-EOT
    AWS_REGION=${var.region}
    AWS_DEFAULT_REGION=${var.region}
    LAKE_BUCKET=${module.lake.name}
    ATHENA_RESULTS_BUCKET=${module.athena_results.name}
    ATHENA_WORKGROUP=${aws_athena_workgroup.lake.name}
    GLUE_JOB_NAME=${aws_glue_job.cleanse.name}
    GLUE_CRAWLER_NAME=${aws_glue_crawler.raw.name}
    SNS_TOPIC_ARN=${aws_sns_topic.alerts.arn}
    GLUE_DATABASE_RAW=${local.raw_database}
  EOT
}
