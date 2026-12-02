# The Glue Data Catalog = the "table of contents" of the lake.
# A database here is just a folder of table definitions (schema + S3 location).
# Athena, Glue jobs and dbt all read the same catalog.

resource "aws_glue_catalog_database" "raw" {
  name        = local.raw_database
  description = "Raw layer: CER postcode CSVs exactly as published (one table per dataset, made by the crawler)"
}

resource "aws_glue_catalog_database" "cleansed" {
  name        = local.cleansed_database
  description = "Cleansed layer: unpivoted, typed, de-duplicated Parquet (Glue job output)"
}

resource "aws_glue_catalog_database" "curated" {
  name         = local.curated_database
  description  = "Curated layer: dbt staging views and mart tables"
  location_uri = "s3://${module.lake.name}/curated/"
}

locals {
  # Must match OUTPUT_COLUMNS in glue/solar_transforms.py (a PyTest checks that list).
  # The two partition columns (dataset, year) are declared separately below.
  cleansed_columns = [
    { name = "postcode", type = "string", comment = "4-digit postcode of the installation (0000 = unknown)" },
    { name = "state", type = "string", comment = "Derived from Australia Post postcode ranges" },
    { name = "technology", type = "string", comment = "solar_pv, battery, solar_water_heater, ..." },
    { name = "measure", type = "string", comment = "installations or capacity" },
    { name = "unit", type = "string", comment = "count, kW or kWh (from the CER header)" },
    { name = "month", type = "int", comment = "1-12" },
    { name = "value", type = "double", comment = "Installations (count) or capacity in that month" },
    { name = "source_load_date", type = "string", comment = "Which raw load the value came from" },
    { name = "ingested_at", type = "timestamp", comment = "When Glue wrote the row (UTC)" },
  ]
}

# We define the cleansed table ourselves ("schema as code") instead of crawling it.
# Partition projection: Athena works out the partitions (dataset x year) from these
# settings, so nobody has to run MSCK REPAIR TABLE or a crawler after each load.
resource "aws_glue_catalog_table" "installations_monthly" {
  name          = "installations_monthly"
  database_name = aws_glue_catalog_database.cleansed.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                    = "TRUE"
    classification              = "parquet"
    "parquet.compression"       = "SNAPPY"
    "projection.enabled"        = "true"
    "projection.dataset.type"   = "enum"
    "projection.dataset.values" = join(",", local.datasets)
    "projection.year.type"      = "integer"
    "projection.year.range"     = "2011,2035"
    "storage.location.template" = "s3://${module.lake.name}/cleansed/installations_monthly/dataset=$${dataset}/year=$${year}"
  }

  partition_keys {
    name = "dataset"
    type = "string"
  }

  partition_keys {
    name = "year"
    type = "int"
  }

  storage_descriptor {
    location      = "s3://${module.lake.name}/cleansed/installations_monthly/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = local.cleansed_columns
      content {
        name    = columns.value.name
        type    = columns.value.type
        comment = columns.value.comment
      }
    }
  }
}

# Cells that failed a hard rule (bad postcode, not a number, negative, ...), with the reason.
resource "aws_glue_catalog_table" "installations_rejected" {
  name          = "installations_rejected"
  database_name = aws_glue_catalog_database.cleansed.name
  table_type    = "EXTERNAL_TABLE"

  parameters = {
    EXTERNAL                                    = "TRUE"
    classification                              = "parquet"
    "projection.enabled"                        = "true"
    "projection.source_load_date.type"          = "date"
    "projection.source_load_date.format"        = "yyyy-MM-dd"
    "projection.source_load_date.range"         = "2025-01-01,NOW"
    "projection.source_load_date.interval"      = "1"
    "projection.source_load_date.interval.unit" = "DAYS"
    "projection.dataset.type"                   = "enum"
    "projection.dataset.values"                 = join(",", local.datasets)
    "storage.location.template"                 = "s3://${module.lake.name}/cleansed/installations_rejected/source_load_date=$${source_load_date}/dataset=$${dataset}"
  }

  partition_keys {
    name = "source_load_date"
    type = "string"
  }

  partition_keys {
    name = "dataset"
    type = "string"
  }

  storage_descriptor {
    location      = "s3://${module.lake.name}/cleansed/installations_rejected/"
    input_format  = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat"

    ser_de_info {
      serialization_library = "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe"
    }

    dynamic "columns" {
      for_each = [
        { name = "postcode", type = "string" },
        { name = "state", type = "string" },
        { name = "technology", type = "string" },
        { name = "measure", type = "string" },
        { name = "unit", type = "string" },
        { name = "year", type = "int" },
        { name = "month", type = "int" },
        { name = "value_text", type = "string" },
        { name = "reject_reason", type = "string" },
        { name = "ingested_at", type = "timestamp" },
      ]
      content {
        name = columns.value.name
        type = columns.value.type
      }
    }
  }
}
