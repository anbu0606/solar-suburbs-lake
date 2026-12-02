# Writes your current (short-lived) AWS credentials into airflow/.aws.env so the
# Airflow container can use them. Re-run when they expire. The file is git-ignored.
#   .\scripts\export_aws_env.ps1
$target = Join-Path $PSScriptRoot "..\airflow\.aws.env"
# ascii, not PowerShell's default UTF-16: docker compose can't read UTF-16 env files.
aws configure export-credentials --format env-no-export | Out-File -Encoding ascii $target
if ($LASTEXITCODE -eq 0) { Write-Host "Wrote $target" -ForegroundColor Green } else { Write-Host "Run 'aws login' first" -ForegroundColor Red }
