-- Stage 4: rooftop solar systems installed per state per year (from the dbt mart).
SELECT year, state, sum(installations) AS systems, round(sum(capacity) / 1000, 1) AS capacity_mw
FROM solar_curated.mart_state_monthly
WHERE technology = 'solar_pv'
GROUP BY year, state
ORDER BY year, state;
