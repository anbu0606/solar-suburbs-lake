# Stage 4b: let Snowflake READ the cleansed Parquet in S3, and nothing else.
#
# How Snowflake gets into your AWS account (a "storage integration"):
#   1. Terraform creates this IAM role (first apply: it trusts only your own account).
#   2. In Snowflake you create a storage integration that names this role's ARN.
#   3. DESC INTEGRATION shows two values Snowflake made for you:
#        STORAGE_AWS_IAM_USER_ARN   (Snowflake's own AWS user)
#        STORAGE_AWS_EXTERNAL_ID    (a shared secret that stops other Snowflake customers using your role)
#   4. Put both in terraform.tfvars and apply again: now ONLY that Snowflake user,
#      presenting that external ID, can assume the role.
# No passwords or access keys are created or stored anywhere.

variable "snowflake_iam_user_arn" {
  description = "STORAGE_AWS_IAM_USER_ARN from DESC INTEGRATION SOLAR_S3_INT (empty until step 3)."
  type        = string
  default     = ""
}

variable "snowflake_external_id" {
  description = "STORAGE_AWS_EXTERNAL_ID from DESC INTEGRATION SOLAR_S3_INT (empty until step 3)."
  type        = string
  default     = ""
}

variable "snowflake_auth" {
  description = <<-EOT
    How Snowflake reads S3:
      "integration" (default, best practice): storage integration assumes the IAM role above.
      "iam_user": fallback when an AWS Organizations policy blocks outside accounts
                  from assuming roles. A dedicated IAM user with the SAME read-only policy;
                  its access key is made with the CLI (never in Terraform state) and pasted
                  into the Snowflake stage. Same pattern as CloudPose's deploy user.
  EOT
  type        = string
  default     = "integration"
  validation {
    condition     = contains(["integration", "iam_user"], var.snowflake_auth)
    error_message = "snowflake_auth must be \"integration\" or \"iam_user\"."
  }
}

locals {
  snowflake_ready = var.snowflake_iam_user_arn != "" && var.snowflake_external_id != ""
}

data "aws_iam_policy_document" "snowflake_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "AWS"
      identifiers = [local.snowflake_ready ? var.snowflake_iam_user_arn : "arn:aws:iam::${local.account_id}:root"]
    }
    condition {
      test     = "StringEquals"
      variable = "sts:ExternalId"
      values   = [local.snowflake_ready ? var.snowflake_external_id : "not-set-yet"]
    }
  }
}

resource "aws_iam_role" "snowflake" {
  name               = "${var.project}-snowflake-role"
  description        = "Snowflake storage integration: read-only access to the cleansed layer"
  assume_role_policy = data.aws_iam_policy_document.snowflake_assume.json
}

data "aws_iam_policy_document" "snowflake_read" {
  statement {
    sid       = "ReadCleansedFiles"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${module.lake.arn}/cleansed/*"]
  }

  statement {
    sid       = "ListCleansedPrefixOnly"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [module.lake.arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["cleansed/*"]
    }
  }
}

resource "aws_iam_role_policy" "snowflake_read" {
  name   = "read-cleansed"
  role   = aws_iam_role.snowflake.id
  policy = data.aws_iam_policy_document.snowflake_read.json
}

# Fallback reader (only when snowflake_auth = "iam_user"). force_destroy stays false:
# the org SCP denies iam:DeleteLoginProfile (see CloudPose). Before terraform destroy,
# delete its access key: aws iam delete-access-key --user-name <name> --access-key-id <id>
resource "aws_iam_user" "snowflake_reader" {
  count = var.snowflake_auth == "iam_user" ? 1 : 0
  name  = "${var.project}-snowflake-reader"
}

resource "aws_iam_user_policy" "snowflake_reader" {
  count  = var.snowflake_auth == "iam_user" ? 1 : 0
  name   = "read-cleansed"
  user   = aws_iam_user.snowflake_reader[0].name
  policy = data.aws_iam_policy_document.snowflake_read.json
}

output "snowflake_reader_user" {
  value = var.snowflake_auth == "iam_user" ? aws_iam_user.snowflake_reader[0].name : null
}

output "snowflake_role_arn" {
  value = aws_iam_role.snowflake.arn
}

# Ready-to-run Snowflake SQL with your role ARN and bucket filled in:
#   terraform output -raw snowflake_setup_sql | Out-File -Encoding utf8 ..\..\snowflake\setup.sql
#   terraform output -raw snowflake_load_sql  | Out-File -Encoding utf8 ..\..\snowflake\load.sql
output "snowflake_setup_sql" {
  value = templatefile("${path.module}/../../snowflake/setup.sql.tftpl", {
    role_arn = aws_iam_role.snowflake.arn
    bucket   = module.lake.name
  })
}

output "snowflake_load_sql" {
  value = templatefile("${path.module}/../../snowflake/load.sql.tftpl", {
    bucket = module.lake.name
    auth   = var.snowflake_auth
  })
}
