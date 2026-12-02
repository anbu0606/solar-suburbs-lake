-- Stage 3: which cells failed a hard rule, and why?
SELECT source_load_date, dataset, reject_reason, count(*) AS cells
FROM solar_cleansed.installations_rejected
GROUP BY source_load_date, dataset, reject_reason
ORDER BY cells DESC;
