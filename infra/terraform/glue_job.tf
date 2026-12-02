# Upload the job code. etag = file hash, so editing the .py file and running
# `terraform apply` re-uploads it automatically.
resource "aws_s3_object" "job_script" {
  bucket = module.glue_assets.name
  key    = "glue/scripts/cleanse_solar_job.py"
  source = "${path.module}/../../glue/cleanse_solar_job.py"
  etag   = filemd5("${path.module}/../../glue/cleanse_solar_job.py")
}

# The two helper modules the job imports (rules + dataset list).
resource "aws_s3_object" "libs" {
  for_each = toset(["solar_transforms.py", "solar_datasets.py"])

  bucket = module.glue_assets.name
  key    = "glue/libs/${each.value}"
  source = "${path.module}/../../glue/${each.value}"
  etag   = filemd5("${path.module}/../../glue/${each.value}")
}

# Our own log group with a 14-day retention (default Glue log groups keep logs forever).
resource "aws_cloudwatch_log_group" "glue" {
  name              = "/aws-glue/${var.project}"
  retention_in_days = 14
}

resource "aws_glue_job" "cleanse" {
  name              = "${var.project}-cleanse"
  description       = "raw CER CSVs (wide) -> cleansed long Parquet by dataset/year"
  role_arn          = aws_iam_role.glue.arn
  glue_version      = "5.0" # Spark 3.5, Python 3.11
  worker_type       = var.glue_worker_type
  number_of_workers = var.glue_number_of_workers
  timeout           = var.glue_timeout_minutes
  max_retries       = 0 # fail loudly; Airflow decides about retries

  execution_property {
    max_concurrent_runs = 1 # two runs at once would fight over the bookmark
  }

  command {
    name            = "glueetl"
    script_location = "s3://${module.glue_assets.name}/${aws_s3_object.job_script.key}"
    python_version  = "3"
  }

  default_arguments = {
    "--job-language"                     = "python"
    "--job-bookmark-option"              = "job-bookmark-enable" # incremental loads
    "--extra-py-files"                   = join(",", [for o in aws_s3_object.libs : "s3://${module.glue_assets.name}/${o.key}"])
    "--TempDir"                          = "s3://${module.glue_assets.name}/glue/temp/"
    "--enable-metrics"                   = "true"
    "--enable-job-insights"              = "true"
    "--enable-continuous-cloudwatch-log" = "true"
    "--continuous-log-logGroup"          = aws_cloudwatch_log_group.glue.name
    "--enable-glue-datacatalog"          = "true"
    # Our own arguments, read with getResolvedOptions in the script:
    "--raw_database"  = aws_glue_catalog_database.raw.name
    "--cleansed_path" = "s3://${module.lake.name}/cleansed/installations_monthly/"
    "--rejected_path" = "s3://${module.lake.name}/cleansed/installations_rejected/"
    "--force_fail"    = "false"
  }
}
