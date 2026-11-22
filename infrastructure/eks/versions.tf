terraform {
  required_version = ">= 1.10, < 2.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  dynamic "assume_role" {
    for_each = var.assume_role_arn == null ? [] : [var.assume_role_arn]
    content {
      role_arn     = assume_role.value
      session_name = "spark-bench-terraform"
    }
  }
  default_tags {
    tags = merge(var.tags, { Project = "spark-engine-benchmarks", Environment = var.environment, ManagedBy = "terraform" })
  }
}

data "aws_partition" "current" {}
data "aws_caller_identity" "current" {}
data "aws_availability_zones" "available" { state = "available" }

locals {
  name              = "${var.name}-${var.environment}"
  ecr_repositories  = var.ecr_repository_names != null ? var.ecr_repository_names : toset([for e in setunion(var.enabled_engines, toset(["oss"])) : "spark-bench/${e}" if e != "quanton"])
  create_vpc        = var.existing_vpc_id == null
  vpc_id            = local.create_vpc ? aws_vpc.benchmark[0].id : var.existing_vpc_id
  subnet_ids        = local.create_vpc ? [for s in aws_subnet.private : s.id] : var.existing_private_subnet_ids
  worker_az         = var.worker_availability_zone != null ? var.worker_availability_zone : (local.create_vpc ? local.azs[0] : try(data.aws_subnet.existing[var.existing_private_subnet_ids[0]].availability_zone, null))
  worker_subnet_ids = local.create_vpc ? [for s in aws_subnet.private : s.id if s.availability_zone == local.worker_az] : [for id in var.existing_private_subnet_ids : id if data.aws_subnet.existing[id].availability_zone == local.worker_az]
  azs               = length(var.availability_zones) > 0 ? var.availability_zones : slice(data.aws_availability_zones.available.names, 0, 2)
  partition         = data.aws_partition.current.partition
  bucket_name       = var.bucket_name == null ? "${local.name}-${var.account_id}-${var.region}" : var.bucket_name
  oidc_issuer       = aws_eks_cluster.benchmark.identity[0].oidc[0].issuer
  oidc_hostpath     = trimprefix(local.oidc_issuer, "https://")
}
