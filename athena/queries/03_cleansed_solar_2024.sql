-- Stage 3, query B of the scan comparison: rooftop solar installed in 2024, from
-- cleansed Parquet. Partition pruning (dataset + year folders) + column pruning
-- (only "value" is read). scripts/athena_scan_compare.py runs the raw CSV version.
SELECT sum(value) AS solar_installations_2024
FROM solar_cleansed.installations_monthly
WHERE dataset = 'solar_pv_installations'
  AND year = 2024;
