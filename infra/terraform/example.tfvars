# Copy to terraform.tfvars (git-ignored) and fill in.
alert_email = "anbuchandran06@gmail.com"

# Optional overrides
# project                = "solar-suburbs-lake"
# glue_number_of_workers = 2
# glue_timeout_minutes   = 15

# Stage 4b (Snowflake): fill these from DESC INTEGRATION SOLAR_S3_INT, then terraform apply again.
# snowflake_iam_user_arn = "arn:aws:iam::<snowflake-account>:user/..."
# snowflake_external_id  = "ABC12345_SFCRole=..."
# Fallback if an AWS org policy blocks Snowflake from assuming the role:
# snowflake_auth = "iam_user"
