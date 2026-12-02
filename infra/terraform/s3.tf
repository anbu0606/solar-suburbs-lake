data "aws_caller_identity" "me" {}

locals {
  account_id = data.aws_caller_identity.me.account_id

  # Database names are fixed because SQL files, dbt and the reconciliation refer to them.
  raw_database      = "solar_raw"
  cleansed_database = "solar_cleansed"
  curated_database  = "solar_curated"

  # Must match DATASET_NAMES in glue/solar_datasets.py (the crawler makes one raw
  # table per dataset folder; partition projection lists them for the cleansed table).
  datasets = [
    "solar_pv_installations", "solar_pv_capacity", "battery_installations", "battery_capacity",
    "solar_water_heater_installations", "heat_pump_installations",
    "wind_installations", "wind_capacity", "hydro_installations", "hydro_capacity",
  ]
}

# 1) The data lake: one bucket, three layers as prefixes.
#    raw/       CER CSVs exactly as published + manifests (row counts, CER totals)
#    cleansed/  typed, de-duplicated, partitioned Parquet (written by Glue)
#    curated/   business-ready tables (written by dbt through Athena)
module "lake" {
  source = "./modules/secure_bucket"
  name   = "${var.project}-${local.account_id}"
}

# 2) Where Athena writes query results (and dbt's temporary files). Short-lived.
module "athena_results" {
  source              = "./modules/secure_bucket"
  name                = "${var.project}-athena-results-${local.account_id}"
  expire_current_days = var.athena_results_retention_days
}

# 3) Glue job code, extra Python files, and Spark temp space.
module "glue_assets" {
  source = "./modules/secure_bucket"
  name   = "${var.project}-glue-assets-${local.account_id}"
}
