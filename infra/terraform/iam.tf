# The IAM role the Glue crawler and the Glue job run as.
# "Assume role" = Glue (the service) is allowed to borrow these permissions.

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${var.project}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# AWS-managed baseline for Glue: Data Catalog access, CloudWatch logs under /aws-glue/*.
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

# Least privilege for S3: only our two buckets, nothing else in the account.
data "aws_iam_policy_document" "glue_s3" {
  statement {
    sid       = "ListOurBuckets"
    actions   = ["s3:ListBucket", "s3:GetBucketLocation"]
    resources = [module.lake.arn, module.glue_assets.arn]
  }

  statement {
    sid       = "ReadRawWriteCleansed"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${module.lake.arn}/raw/*", "${module.lake.arn}/cleansed/*"]
  }

  # Spark/Glue also writes empty "<folder>_$folder$" marker objects NEXT TO the
  # prefix it writes into (e.g. "cleansed_$folder$" beside "cleansed/").
  # Without this the job fails with AccessDenied on s3:PutObject ...cleansed_$folder$.
  # (A "$" not followed by "{" is a plain character in Terraform strings.)
  statement {
    sid       = "GlueFolderMarkers"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${module.lake.arn}/*_$folder$"]
  }

  statement {
    sid       = "GlueAssetsAndTemp"
    actions   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"]
    resources = ["${module.glue_assets.arn}/*"]
  }

  statement {
    sid       = "OwnLogGroup"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:AssociateKmsKey"]
    resources = ["${aws_cloudwatch_log_group.glue.arn}:*"]
  }
}

resource "aws_iam_role_policy" "glue_s3" {
  name   = "lake-access"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_s3.json
}
