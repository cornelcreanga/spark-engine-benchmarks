locals {
  glue_database_name = var.glue_database_name != null ? var.glue_database_name : replace(local.name, "-", "_")
  glue_catalog_arn   = "arn:${local.partition}:glue:${var.region}:${var.account_id}:catalog"
  glue_database_arn  = "arn:${local.partition}:glue:${var.region}:${var.account_id}:database/${local.glue_database_name}"
}

resource "aws_glue_catalog_database" "benchmark" {
  count        = var.catalog_backend == "glue" ? 1 : 0
  catalog_id   = var.account_id
  name         = local.glue_database_name
  location_uri = "s3://${aws_s3_bucket.benchmark.id}/warehouse/${local.glue_database_name}"
  # Keep this benchmark database IAM-controlled without changing account-wide Lake Formation defaults.
  create_table_default_permission {
    permissions = ["ALL"]
    principal { data_lake_principal_identifier = "IAM_ALLOWED_PRINCIPALS" }
  }
}

# Glue REST API action mapping: https://docs.aws.amazon.com/glue/latest/dg/iceberg-rest-apis.html
# Database lifecycle is owned by Terraform; Spark only reads its namespace and manages tables.
resource "aws_iam_role_policy" "benchmark_glue" {
  count = var.catalog_backend == "glue" ? 1 : 0
  role  = aws_iam_role.pod["benchmark"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["glue:GetCatalog"], Resource = local.glue_catalog_arn },
      { Effect = "Allow", Action = ["glue:GetDatabase"], Resource = [local.glue_catalog_arn, local.glue_database_arn] },
      {
        Effect   = "Allow"
        Action   = ["glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable", "glue:DeleteTable"]
        Resource = [local.glue_catalog_arn, local.glue_database_arn, "arn:${local.partition}:glue:${var.region}:${var.account_id}:table/${local.glue_database_name}/*"]
      }
    ]
  })
}
