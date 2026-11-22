output "connection" {
  description = "Non-secret connection settings used by scripts/infra/eks-configure.py."
  value = {
    enabled_engines = sort(tolist(setunion(var.enabled_engines, toset(["oss"]))))
    quanton = {
      enabled            = contains(var.enabled_engines, "quanton")
      chart_version      = var.quanton_chart_version
      operator_namespace = var.quanton_operator_namespace
      ai_agent_enabled   = var.quanton_ai_agent_enabled
    }
    catalog = {
      backend   = var.catalog_backend
      uri       = "https://glue.${var.region}.${data.aws_partition.current.dns_suffix}/iceberg"
      warehouse = var.account_id
      namespace = local.glue_database_name
    }
    test_name = var.test_name
    compute = {
      instance_types           = var.instance_types
      worker_availability_zone = local.worker_az
      node_count               = var.node_count
      node_bandwidth_weighting = var.node_bandwidth_weighting
      node_update_strategy     = var.node_update_strategy
      local_storage            = var.node_local_storage
      disk_gib                 = var.node_disk_gib
      disk_type                = var.node_disk_type
      disk_iops                = var.node_disk_iops
      disk_throughput_mib      = var.node_disk_type == "gp3" ? var.node_disk_throughput_mib : null
    }
    account_id           = var.account_id
    region               = var.region
    environment          = var.environment
    cluster_name         = aws_eks_cluster.benchmark.name
    context              = aws_eks_cluster.benchmark.arn
    registry             = "${var.account_id}.dkr.ecr.${var.region}.${data.aws_partition.current.dns_suffix}/"
    warehouse            = "s3://${aws_s3_bucket.benchmark.id}/warehouse"
    pod_role_arn         = aws_iam_role.pod["benchmark"].arn
    namespace            = var.namespace
    image_platform       = "linux/${var.node_architecture}"
    assume_role_arn      = var.assume_role_arn
    benchmark_properties = merge({ "benchmark.repetitions" = "2", "validation.enabled" = "false", "validation.trino.enabled" = "false" }, var.benchmark_properties, var.test_benchmark_properties)
  }
}
output "ecr_repositories" { value = { for name, r in aws_ecr_repository.engine : name => r.repository_url } }
output "bucket_name" { value = aws_s3_bucket.benchmark.id }
output "vpc_id" { value = local.vpc_id }
output "private_subnet_ids" { value = local.subnet_ids }
