# Stage 0: check every tool is installed and that AWS knows who you are.
# Run from the aws-data-lake folder:   .\scripts\stage0_check_tools.ps1
$tools = @(
  @{ Name = "AWS CLI";   Cmd = { aws --version } },
  @{ Name = "Terraform"; Cmd = { terraform version } },
  @{ Name = "Python";    Cmd = { python --version } },
  @{ Name = "Java";      Cmd = { java -version 2>&1 | Select-Object -First 1 } },
  @{ Name = "Docker";    Cmd = { docker --version } },
  @{ Name = "Git";       Cmd = { git --version } }
)
foreach ($t in $tools) {
  try { $out = & $t.Cmd 2>&1 | Select-Object -First 1; Write-Host ("[ok]   {0,-10} {1}" -f $t.Name, $out) -ForegroundColor Green }
  catch { Write-Host ("[MISSING] {0}" -f $t.Name) -ForegroundColor Red }
}
Write-Host "`nAWS identity (should show your account and user):"
aws sts get-caller-identity --output table
Write-Host "`nCloudPose state bucket (reused with a new key):"
$acct = aws sts get-caller-identity --query Account --output text
aws s3api head-bucket --bucket "cloudpose-tfstate-$acct" 2>&1
if ($LASTEXITCODE -eq 0) { Write-Host "[ok]   cloudpose-tfstate-$acct exists" -ForegroundColor Green }
else { Write-Host "[MISSING] state bucket: re-run cloudpose-aws/infra/aws/bootstrap (terraform apply)" -ForegroundColor Red }
