resource "aws_s3_bucket_metric" "requests" {
  count  = var.s3_request_metrics_enabled ? 1 : 0
  bucket = aws_s3_bucket.benchmark.id
  name   = "benchmark-warehouse"
  filter { prefix = "warehouse/" }
}

resource "aws_s3_bucket" "benchmark" {
  bucket        = local.bucket_name
  force_destroy = var.force_destroy_data
}
resource "aws_s3_bucket_public_access_block" "benchmark" {
  bucket                  = aws_s3_bucket.benchmark.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_server_side_encryption_configuration" "benchmark" {
  bucket = aws_s3_bucket.benchmark.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = var.bucket_kms_key_arn == null ? "AES256" : "aws:kms"
      kms_master_key_id = var.bucket_kms_key_arn
    }
    bucket_key_enabled = var.bucket_kms_key_arn != null
  }
}
resource "aws_s3_bucket_policy" "tls" {
  bucket = aws_s3_bucket.benchmark.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "RequireTLS"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.benchmark.arn, "${aws_s3_bucket.benchmark.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}
resource "aws_s3_bucket_lifecycle_configuration" "multipart" {
  bucket = aws_s3_bucket.benchmark.id
  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter { prefix = "" }
    abort_incomplete_multipart_upload { days_after_initiation = 1 }
  }
}
resource "aws_ecr_repository" "engine" {
  for_each             = local.ecr_repositories
  name                 = each.value
  image_tag_mutability = "MUTABLE"
  force_delete         = var.force_destroy_data
  image_scanning_configuration { scan_on_push = true }
  encryption_configuration { encryption_type = "AES256" }
}
# Tagged benchmark images are retained: an engine rebuild reuses its version tag.
resource "aws_ecr_lifecycle_policy" "untagged" {
  for_each   = aws_ecr_repository.engine
  repository = each.value.name
  policy = jsonencode({ rules = [{
    rulePriority = 1
    description  = "Remove old untagged build images"
    selection    = { tagStatus = "untagged", countType = "sinceImagePushed", countUnit = "days", countNumber = 7 }
    action       = { type = "expire" }
  }] })
}
