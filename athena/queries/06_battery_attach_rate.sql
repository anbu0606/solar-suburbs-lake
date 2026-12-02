-- Stage 4: home batteries per 100 new rooftop solar systems, by state, latest months first.
SELECT state, month_start, solar_installations, battery_installations, batteries_per_100_solar
FROM solar_curated.mart_battery_attach_rate
ORDER BY month_start DESC, state;
