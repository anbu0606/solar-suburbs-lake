-- Stage 4: the "solar suburbs": postcodes with the most rooftop systems since 2011.
SELECT postcode, state, solar_installations_since_2011, round(solar_capacity_kw_since_2011 / 1000, 1) AS capacity_mw,
       battery_installations, first_solar_month
FROM solar_curated.dim_postcodes
ORDER BY solar_installations_since_2011 DESC
LIMIT 20;
