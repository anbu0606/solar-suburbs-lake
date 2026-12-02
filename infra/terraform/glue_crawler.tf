# The crawler opens the raw CSVs, guesses the schema, and writes ONE table per
# dataset folder (solar_raw.solar_pv_installations, solar_raw.battery_installations, ...)
# into the Data Catalog. Each load_date=YYYY-MM-DD folder becomes a partition.

# Tell the crawler the CSV definitely has a header row and uses double quotes.
resource "aws_glue_classifier" "csv_with_header" {
  name = "${var.project}-csv-with-header"

  csv_classifier {
    # CER writes numbers of 1,000+ as quoted text with a comma, e.g. "4,462".
    # OpenCSVSerDe understands quotes; the default LazySimpleSerDe would split
    # "4,462" into two columns and shift every later value in that row.
    serde                  = "OpenCSVSerDe"
    contains_header        = "PRESENT"
    delimiter              = ","
    quote_symbol           = "\""
    allow_single_column    = false
    disable_value_trimming = false
  }
}

resource "aws_glue_crawler" "raw" {
  name          = "${var.project}-raw-crawler"
  database_name = aws_glue_catalog_database.raw.name
  role          = aws_iam_role.glue.arn
  classifiers   = [aws_glue_classifier.csv_with_header.name]

  s3_target {
    path = "s3://${module.lake.name}/raw/cer/"
  }

  # Every monthly CER release adds a new month COLUMN, so the crawler must be
  # allowed to update the table schema (UPDATE_IN_DATABASE). That rules out
  # CRAWL_NEW_FOLDERS_ONLY (AWS only allows it with LOG/LOG), so we crawl
  # everything: fine for ~10 small files.
  recrawl_policy {
    recrawl_behavior = "CRAWL_EVERYTHING"
  }

  schema_change_policy {
    update_behavior = "UPDATE_IN_DATABASE"
    delete_behavior = "LOG" # never drop a table because a folder is missing
  }

  configuration = jsonencode({
    Version = 1.0
    Grouping = {
      # s3://bucket(1)/raw(2)/cer(3)/<dataset>(4)/load_date=.../ -> one table per dataset folder
      TableLevelConfiguration = 4
    }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })
}
