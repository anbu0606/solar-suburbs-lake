-- Stage 2: the raw solar file exactly as CER publishes it: one row per postcode,
-- one column per month (wide). Note how awkward this is to query.
SELECT *
FROM solar_raw.solar_pv_installations
LIMIT 10;
