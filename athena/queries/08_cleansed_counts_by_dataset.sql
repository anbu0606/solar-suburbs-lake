-- Stage 4b: the same check as the end of snowflake/load.sql, on Athena.
-- Both warehouses must show identical cells and totals per dataset.
SELECT dataset, count(*) AS cells, round(sum(value), 3) AS total
FROM solar_cleansed.installations_monthly
GROUP BY dataset
ORDER BY dataset;
