# data/

Optional. By default `ingest/land_raw.py` downloads the CSVs straight from cer.gov.au.
Use this folder only if the download is blocked (e.g. a proxy) or you want to work offline:

1. Open https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data
2. Download the **CSV** versions of the "2011 to present and totals" files
   (solar, battery, wind, hydro: installations + capacity; solar water heater and
   air source heat pump: installations).
3. Save them here with their original names, e.g. `sgu-solar-installations-2011-to-present-and-totals.csv`,
   then run `python -m ingest.land_raw --source-dir data ...`.

This folder is git-ignored. Licence: CC BY 4.0. Attribution: "Based on Clean Energy
Regulator material licensed under a Creative Commons Attribution 4.0 licence."
