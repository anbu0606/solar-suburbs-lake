terraform {
  required_version = ">= 1.10.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }

  # Same state bucket as CloudPose (made by cloudpose-aws/infra/aws/bootstrap),
  # but a NEW key, so the two projects never touch each other's state.
  #   terraform init -backend-config="bucket=cloudpose-tfstate-<account-id>"
  backend "s3" {
    key          = "solar-suburbs-lake/terraform.tfstate"
    region       = "ap-southeast-2"
    encrypt      = true
    use_lockfile = true # S3-native lock file (no DynamoDB table needed)
  }
}

provider "aws" {
  region = var.region

  default_tags {
    tags = {
      Project   = "solar-suburbs-lake"
      ManagedBy = "terraform"
      Owner     = "anbu"
    }
  }
}
