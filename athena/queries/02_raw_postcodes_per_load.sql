-- Stage 2: postcodes per load. load_date is a partition column: it comes from the
-- S3 folder name load_date=YYYY-MM-DD, not from the file. Must match the manifest "rows".
SELECT load_date, count(*) AS postcodes
FROM solar_raw.solar_pv_installations
GROUP BY load_date
ORDER BY load_date;
