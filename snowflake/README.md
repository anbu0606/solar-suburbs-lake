# snowflake/ (stage 4b)

`setup.sql.tftpl` and `load.sql.tftpl` are templates: Terraform fills in your IAM role
ARN and bucket name. Generate the runnable files with

    terraform -chdir=infra/terraform output -raw snowflake_setup_sql | Out-File -Encoding utf8 snowflake\setup.sql
    terraform -chdir=infra/terraform output -raw snowflake_load_sql  | Out-File -Encoding utf8 snowflake\load.sql

The generated `setup.sql` / `load.sql` contain your account ID, so they are git-ignored.
