# PROGRESS: Solar Suburbs Lake

Live log. Only things in the "Evidence" column count as done (fact-bank rule: claim only what is built and measured).

## Stage status

| Stage | What | Status | Evidence |
|---|---|---|---|
| 0 | Tools, budget alert | **Done** (3 Nov) | Java 17, 31 PyTest tests passed |
| 1 | Terraform: buckets, Glue, Athena, SNS, EventBridge, alarm | **Done** (3 Nov) | `evidence/stage1_apply.txt`: 52 resources |
| 2 | Land raw + crawl | **Done** (3 Nov), solar files only so far | 2 files, 2,811 postcodes, 189 months (2011-01 to 2026-09), 4,278,887 solar systems, 30,411,285 kW; manifest total = sum of cells |
| 3 | PySpark Glue job, Parquet by dataset/year, bookmarks | **Done** (3-5 Nov) | SUCCEEDED in 141 s (283 DPU-s); re-run 63 s (bookmark); 0 rejected cells; `evidence/athena_scan_compare.txt`: 2024 solar = 319,181 in raw and Parquet, 2.4 MB vs 27 KB scanned (98.9% less) |
| 4 | dbt-athena: 1 staging view, 4 marts, 18 tests | Code ready, **not run yet** | `dbt build` summary |
| 4b | Snowflake: external stage on S3 + COPY INTO + same dbt models (`--target snowflake`) | **Done (2 Dec)**: 108 Parquet files loaded; all 10 datasets match Athena query 08 exactly (2,237,174 cells); 2024 solar = 319,181; `dbt build --target snowflake` PASS=23 ERROR=0. Storage integration designed but blocked by an AWS org policy on cross-account role assumption, so ran with a least-privilege read-only IAM user (`snowflake_auth = "iam_user"`); dbt uses key-pair (JWT) auth | `evidence/stage4b_snowflake_vs_athena.txt`, `stage4b_dbt_build_snowflake.txt`, screenshots in `evidence/Screenshots/` |
| 5 | Airflow DAG + reconciliation vs CER totals + alerts | **Done (1 Dec)**: full run green for all 10 datasets; reconcile passed (2,237,174 cleansed cells = CER published cells, 0 rejected, 6,291,281 installations cleansed = mart); force_fail alert test done. Fixed on the way: Windows-1252 CER file re-encoded to UTF-8 at landing; crawler-skipped partitions now registered by `ingest/raw_serde.py` | `evidence/logs_..._10_11_53..._reconcile_-1_1.txt`, Airflow grid screenshot, alert emails |
| 6 | CI, README, teardown | Code ready, **not run yet** | green CI run, `terraform destroy` output |

## Log

### 25-26 Oct 2026: switched topic, all stages re-coded
- Dataset changed from BITRE road deaths to the CER small-scale installation postcode data (CC BY 4.0), on Anbu's request for a positive topic. Project renamed **Solar Suburbs Lake**. Architecture unchanged.
- Real CER headers checked (Oct 2026): `Small Unit Installation Postcode` / `Small unit postcode` (battery file), `Historic Total ... (2001 - 2010)`, `Jan 2011 - Installation Quantity`, `... - Rated Power Output in kW`, `Total ...`. Solar water heater file currently ends Jun 2026; battery file starts Jul 2025.
- Checked here (cloud sandbox): `pytest` 31 passed (PySpark 3.5.4, Python 3.11); `terraform fmt` + `validate` passed; `dbt parse` passed (dbt 1.10.13, dbt-athena 1.10.2; 5 models, 18 tests); Airflow 3.1.8 DagBag import with 0 errors.
- Local Spark simulation: solar-only run (12 cells) then battery run twice -> 17 cells; solar partitions untouched, re-run idempotent, sums equal the published totals (24 and 6).
- Not run yet: anything against AWS. Next: stage 0 on Anbu's laptop.

### 3-5 Nov 2026: stages 0-3 run on AWS
- First Glue runs failed: AccessDenied on `cleansed_$folder$` (Glue folder markers beside the prefix). Fixed with an IAM statement for `*_$folder$`.
- Raw Athena total (319,451) disagreed with Parquet (319,181): CER quotes numbers of 1,000+ (`"4,462"`) and the crawler's LazySimpleSerDe split them. Confirmed 319,181 with Python, added `ingest/raw_serde.py` (OpenCSVSerde + string columns, also a DAG step). Both layers now agree.

### 25 Nov 2026: stage 4b (Snowflake) coded
- `infra/terraform/snowflake.tf`: read-only IAM role for a Snowflake storage integration (external ID trust, `cleansed/*` only), plus outputs that render `snowflake/setup.sql` and `load.sql`.
- dbt: `--target snowflake` profile, target-aware source, `macros/cross_warehouse.sql` (month_start, year_month via adapter.dispatch). `dbt parse` passes for both targets (5 models, 18 tests); `terraform validate` passes.

## Numbers to fill in (for the fact bank and resume)

| Number | Value | From |
|---|---|---|
| Terraform resources created | | `terraform apply` summary |
| Postcodes and month cells landed (all 10 files) | | manifests |
| Cleansed / rejected cells | | Glue log lines |
| Our totals = CER published totals (datasets matched) | /10 | reconcile JSON |
| Athena data scanned: raw CSV vs Parquet (2024 solar) | | `athena_scan_compare.txt` |
| Glue run time and DPU-hours | | Glue console |
| dbt: models built, tests passed / warned | | `dbt build` summary |
| Airflow end-to-end run time | | Airflow UI |
| Alert emails received (Glue fail, DQ alarm) | yes/no | inbox screenshots |
