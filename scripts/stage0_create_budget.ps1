# Stage 0: an AWS Budget that emails you BEFORE anything gets expensive.
#   .\scripts\stage0_create_budget.ps1 -Email you@example.com -LimitUsd 10
param(
  [Parameter(Mandatory = $true)] [string] $Email,
  [double] $LimitUsd = 10
)
$acct = aws sts get-caller-identity --query Account --output text
$name = "solar-suburbs-lake-monthly"

$existing = aws budgets describe-budgets --account-id $acct --query "Budgets[?BudgetName=='$name'].BudgetName" --output text
if ($existing) { Write-Host "Budget '$name' already exists, nothing to do."; exit 0 }

$budget = @{
  BudgetName  = $name
  BudgetLimit = @{ Amount = "$LimitUsd"; Unit = "USD" }
  TimeUnit    = "MONTHLY"
  BudgetType  = "COST"
}
# Three emails: 50% actual, 80% actual, 100% forecast (AWS predicts you'll go over).
$notifications = @(
  @{ Notification = @{ NotificationType = "ACTUAL";     ComparisonOperator = "GREATER_THAN"; Threshold = 50;  ThresholdType = "PERCENTAGE" }; Subscribers = @(@{ SubscriptionType = "EMAIL"; Address = $Email }) },
  @{ Notification = @{ NotificationType = "ACTUAL";     ComparisonOperator = "GREATER_THAN"; Threshold = 80;  ThresholdType = "PERCENTAGE" }; Subscribers = @(@{ SubscriptionType = "EMAIL"; Address = $Email }) },
  @{ Notification = @{ NotificationType = "FORECASTED"; ComparisonOperator = "GREATER_THAN"; Threshold = 100; ThresholdType = "PERCENTAGE" }; Subscribers = @(@{ SubscriptionType = "EMAIL"; Address = $Email }) }
)
$tmp = New-Item -ItemType Directory -Force -Path (Join-Path $env:TEMP "solar-budget")
$budget        | ConvertTo-Json -Depth 6 | Out-File -Encoding ascii "$tmp\budget.json"
$notifications | ConvertTo-Json -Depth 6 | Out-File -Encoding ascii "$tmp\notifications.json"

aws budgets create-budget --account-id $acct `
  --budget "file://$tmp\budget.json" `
  --notifications-with-subscribers "file://$tmp\notifications.json"
if ($LASTEXITCODE -eq 0) { Write-Host "Budget '$name' created: $LimitUsd USD/month, alerts to $Email" -ForegroundColor Green }
