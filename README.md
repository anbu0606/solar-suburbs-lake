# Solar Suburbs Lake

**Australia's rooftop solar and home battery boom, postcode by postcode, on an AWS data lake.**

A batch data pipeline on AWS. Every month the Clean Energy Regulator (CER) publishes how many solar panels, home batteries, solar water heaters, heat pumps and small wind/hydro systems were installed in every Australian postcode. This project lands those files in an S3 data lake (raw, cleansed, curated), **unpivots** them from wide to long with a **PySpark AWS Glue job** (partitioned Parquet, incremental loads), models them with **dbt on Amazon Athena**, and runs everything from an **Apache Airflow** DAG. The DAG finishes by **reconciling our totals against the CER's own published totals** and alerts through **CloudWatch/SNS**. All infrastructure is **Terraform**, and **GitHub Actions** CI checks the code.

```mermaid
flowchart LR
    A[cer.gov.au<br/>10 monthly CSVs] -->|land_raw.py| B[(S3 raw/cer/<br/>CSV as published + manifests)]
    B -->|Glue crawler| C[[solar_raw<br/>1 table per file]]
    C -->|Glue PySpark job<br/>unpivot, bookmarks| D[(S3 cleansed/<br/>Parquet by dataset/year)]
    D --> E[[solar_cleansed<br/>partition projection]]
    E -->|dbt-athena| F[(S3 curated/<br/>fact, dim, marts)]
    F --> G{{reconcile.py<br/>vs CER totals}}
    G -->|metric| H[CloudWatch alarm]
    D -.->|Glue FAILED event| I[EventBridge]
    H --> J[SNS email]
    I --> J
```

## Dataset

**Small-scale installation postcode data**, [Clean Energy Regulator](https://cer.gov.au/markets/reports-and-data/small-scale-installation-postcode-data), updated monthly. Ten "2011 to present" files: solar PV, batteries (reported from 1 July 2025), small wind and small hydro (installations and capacity), and solar water heaters and air source heat pumps (installations). Licence: **CC BY 4.0**. *Based on Clean Energy Regulator material licensed under a Creative Commons Attribution 4.0 licence.*

## Questions the curated layer answers

- How many rooftop solar systems (and MW) were installed per state, per year? (`05_solar_by_state_and_year`)
- Which postcodes are Australia's "solar suburbs"? (`07_top_solar_postcodes`)
- Since July 2025, how many home batteries go in for every 100 new solar systems, by state? (`06_battery_attach_rate`)

## Layout

| Path | What it is | Stage |
|---|---|---|
| `scripts/stage0_*.ps1` | Tool check, AWS Budget alert | 0 |
| `infra/terraform/` | All AWS resources (3 secure buckets via a module, Glue DBs/tables/crawler/job, IAM, Athena workgroup + saved queries, SNS, EventBridge, CloudWatch alarm) | 1 |
| `glue/solar_datasets.py` | The 10 CER files + header parsing (single source of truth) | 1-5 |
| `ingest/land_raw.py` | Download CSVs -> S3 raw (byte for byte) + manifests with CER totals | 2 |
| `athena/queries/` | 7 saved queries (also deployed by Terraform) | 2-4 |
| `glue/solar_transforms.py` | Unpivot + cleansing rules as plain PySpark functions | 3 |
| `glue/cleanse_solar_job.py` | The Glue job: catalog -> transforms -> Parquet | 3 |
| `scripts/athena_scan_compare.py` | Evidence: same question on raw CSV vs Parquet, same answer, bytes scanned | 3 |
| `dbt/solar_suburbs/` | dbt project: 1 staging view, 4 marts, 18 tests; runs on Athena and Snowflake | 4, 4b |
| `snowflake/`, `infra/terraform/snowflake.tf` | Snowflake storage integration (read-only IAM role), stage, COPY INTO | 4b |
| `pipeline_checks/` | Athena helper + reconciliation/quality checks + metric | 5 |
| `airflow/` | Dockerfile, compose (Airflow 3.1 standalone), the DAG | 5 |
| `.github/workflows/ci.yml` | PyTest, terraform fmt/validate, dbt parse, DAG import | 6 |
| `tests/` | 31 PyTest tests (local PySpark, fakes for AWS) | 3-6 |
| `PROGRESS.md` | Live log and evidence index | all |

## Run it (PowerShell, from this folder)

```powershell
# 0. Tools + budget
aws login
aws configure export-credentials --format powershell | Invoke-Expression
.\scripts\stage0_check_tools.ps1
.\scripts\stage0_create_budget.ps1 -Email you@example.com -LimitUsd 10

# 1. Infrastructure
cd infra\terraform
copy example.tfvars terraform.tfvars        # put your email in it
$acct = aws sts get-caller-identity --query Account --output text
terraform init -backend-config="bucket=cloudpose-tfstate-$acct"
terraform plan -out tfplan
terraform apply tfplan                       # then click the SNS confirmation email
terraform output -raw env_file | Out-File -Encoding ascii ..\..\airflow\.env
cd ..\..

# 2. Land the solar files first (incremental demo, part 1), then crawl
py -3.11 -m venv .venv; .\.venv\Scripts\Activate.ps1; pip install -r requirements-dev.txt
Get-Content airflow\.env | ForEach-Object { $k,$v = $_ -split '=',2; if ($k) { Set-Item "env:$k" $v } }
python -m ingest.land_raw --bucket $env:LAKE_BUCKET --datasets solar_pv_installations,solar_pv_capacity
aws glue start-crawler --name solar-suburbs-lake-raw-crawler

# 3. Tests, the Glue job, the scan comparison
python -m pytest
aws glue start-job-run --job-name solar-suburbs-lake-cleanse
python scripts\athena_scan_compare.py

# 4. dbt
cd dbt\solar_suburbs; pip install dbt-core==1.10.13 dbt-athena==1.10.2
dbt debug --profiles-dir .; dbt build --profiles-dir .; dbt docs generate --profiles-dir .
cd ..\..

# 5. Airflow: land ALL files (incremental demo, part 2), then break it on purpose
.\scripts\export_aws_env.ps1
cd airflow; docker compose up --build        # http://localhost:8080
#   Trigger solar_suburbs_lake_pipeline with {}  (all 10 files)
#   Then trigger with {"force_fail": true} to see the alert emails

# 6. Push to GitHub (CI runs), save evidence, then tear down
terraform -chdir=infra/terraform destroy
```

## Cost guardrails

- AWS Budget email at 50% / 80% / 100% forecast of US$10 (stage 0).
- Glue: 2 x G.1X workers, 15-minute timeout, no retries, max 1 concurrent run.
- Athena: workgroup refuses any query over 1 GiB scanned; result files expire after 7 days.
- No NAT gateway, no Redshift, no EMR, no MWAA (Airflow runs on your laptop).
- `terraform destroy` removes everything (buckets use `force_destroy`).

## Security notes

- Buckets: SSE-S3 encryption, versioning, public access blocked, TLS-only policy, ACLs off.
- Glue role: AWS-managed Glue policy plus S3 access scoped to this project's buckets and prefixes.
- CI needs no AWS credentials (it validates; it does not deploy).
- Never commit `.env`, `.aws.env`, `*.tfvars` or `*.tfstate` (all git-ignored).
