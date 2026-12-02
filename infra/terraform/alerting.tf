# Alerting: anything that goes wrong ends up as an email.
#
#   Glue job FAILED/TIMEOUT/ERROR  --EventBridge rule-->  SNS topic --> email
#   Crawler Failed                 --EventBridge rule-->  SNS topic --> email
#   DataQualityFailures >= 1       --CloudWatch alarm-->  SNS topic --> email
#   Airflow task fails             --on_failure_callback (boto3 publish) --> SNS

resource "aws_sns_topic" "alerts" {
  name = "${var.project}-alerts"
}

resource "aws_sns_topic_subscription" "email" {
  topic_arn = aws_sns_topic.alerts.arn
  protocol  = "email"
  endpoint  = var.alert_email # AWS emails a confirmation link: click it or nothing arrives
}

# Who may publish to the topic: EventBridge (only our rules) and CloudWatch alarms.
data "aws_iam_policy_document" "alerts_topic" {
  statement {
    sid       = "EventBridgeRules"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "Service"
      identifiers = ["events.amazonaws.com"]
    }
    condition {
      test     = "ArnEquals"
      variable = "aws:SourceArn"
      values   = [aws_cloudwatch_event_rule.glue_job_failed.arn, aws_cloudwatch_event_rule.crawler_failed.arn]
    }
  }

  statement {
    sid       = "CloudWatchAlarms"
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "Service"
      identifiers = ["cloudwatch.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }

  statement {
    sid       = "AccountPrincipals" # you / Airflow running with your credentials
    actions   = ["sns:Publish"]
    resources = [aws_sns_topic.alerts.arn]
    principals {
      type        = "AWS"
      identifiers = ["arn:aws:iam::${local.account_id}:root"]
    }
  }
}

resource "aws_sns_topic_policy" "alerts" {
  arn    = aws_sns_topic.alerts.arn
  policy = data.aws_iam_policy_document.alerts_topic.json
}

# EventBridge: AWS services emit events ("Glue Job State Change"); a rule matches
# the ones we care about and sends them to a target.
resource "aws_cloudwatch_event_rule" "glue_job_failed" {
  name        = "${var.project}-glue-job-failed"
  description = "Glue cleanse job ended badly"
  event_pattern = jsonencode({
    source        = ["aws.glue"]
    "detail-type" = ["Glue Job State Change"]
    detail = {
      jobName = [aws_glue_job.cleanse.name]
      state   = ["FAILED", "TIMEOUT", "ERROR"]
    }
  })
}

resource "aws_cloudwatch_event_target" "glue_job_failed" {
  rule = aws_cloudwatch_event_rule.glue_job_failed.name
  arn  = aws_sns_topic.alerts.arn

  # Turn the raw JSON event into a readable sentence for the email.
  input_transformer {
    input_paths = {
      job   = "$.detail.jobName"
      state = "$.detail.state"
      run   = "$.detail.jobRunId"
      msg   = "$.detail.message"
    }
    input_template = "\"Solar Suburbs Lake alert: Glue job <job> finished as <state> (run <run>). Message: <msg>\""
  }
}

resource "aws_cloudwatch_event_rule" "crawler_failed" {
  name        = "${var.project}-crawler-failed"
  description = "Raw crawler failed"
  event_pattern = jsonencode({
    source        = ["aws.glue"]
    "detail-type" = ["Glue Crawler State Change"]
    detail = {
      crawlerName = [aws_glue_crawler.raw.name]
      state       = ["Failed"]
    }
  })
}

resource "aws_cloudwatch_event_target" "crawler_failed" {
  rule = aws_cloudwatch_event_rule.crawler_failed.name
  arn  = aws_sns_topic.alerts.arn
}

# CloudWatch alarm on the custom metric that pipeline_checks/reconcile.py publishes.
resource "aws_cloudwatch_metric_alarm" "data_quality" {
  alarm_name          = "${var.project}-data-quality-failures"
  alarm_description   = "Reconciliation / data-quality checks failed for a CER load"
  namespace           = "SolarSuburbsLake"
  metric_name         = "DataQualityFailures"
  dimensions          = { Pipeline = "solar-suburbs" }
  statistic           = "Maximum"
  period              = 300
  evaluation_periods  = 1
  threshold           = 1
  comparison_operator = "GreaterThanOrEqualToThreshold"
  treat_missing_data  = "notBreaching" # no run = no data = not an alarm
  alarm_actions       = [aws_sns_topic.alerts.arn]
  ok_actions          = [aws_sns_topic.alerts.arn]
}
