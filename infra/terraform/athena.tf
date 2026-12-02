# An Athena workgroup = a named bucket of settings and limits for queries.
resource "aws_athena_workgroup" "lake" {
  name          = "${var.project}-wg"
  force_destroy = true # lets terraform destroy remove it even with query history

  configuration {
    enforce_workgroup_configuration    = true # clients (dbt, console) can't override these settings
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff # cost guardrail

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${module.athena_results.name}/athena/"
      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# Saved ("named") queries: every .sql file in athena/queries shows up in the
# Athena console under Saved queries, in this workgroup.
resource "aws_athena_named_query" "saved" {
  for_each = fileset("${path.module}/../../athena/queries", "*.sql")

  name      = trimsuffix(each.value, ".sql")
  workgroup = aws_athena_workgroup.lake.id
  database  = aws_glue_catalog_database.cleansed.name
  query     = file("${path.module}/../../athena/queries/${each.value}")
}
