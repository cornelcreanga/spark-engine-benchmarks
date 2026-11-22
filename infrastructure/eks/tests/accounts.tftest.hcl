# All runs use an in-process mock AWS provider; no AWS credentials or resources are used.
mock_provider "aws" {
  mock_data "aws_partition" {
    defaults = { partition = "aws", dns_suffix = "amazonaws.com" }
  }
  mock_data "aws_caller_identity" {
    defaults = { account_id = "111122223333", arn = "arn:aws:iam::111122223333:role/TestAdmin" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-central-1a", "eu-central-1b"] }
  }
  mock_data "aws_eks_addon_version" {
    defaults = { version = "v1.0.0-eksbuild.1" }
  }
  mock_resource "aws_launch_template" {
    defaults = { id = "lt-1234567890abcdef0", latest_version = 1 }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::111122223333:role/MockRole" }
  }
  mock_resource "aws_iam_openid_connect_provider" {
    defaults = { arn = "arn:aws:iam::111122223333:oidc-provider/oidc.eks.eu-central-1.amazonaws.com/id/TEST" }
  }
  mock_resource "aws_eks_cluster" {
    defaults = {
      arn      = "arn:aws:eks:eu-central-1:111122223333:cluster/spark-bench-test"
      identity = [{ oidc = [{ issuer = "https://oidc.eks.eu-central-1.amazonaws.com/id/TEST" }] }]
    }
  }
  mock_resource "aws_s3_bucket" {
    defaults = { arn = "arn:aws:s3:::spark-bench-test", id = "spark-bench-test" }
  }
}
variables {
  account_id           = "111122223333"
  region               = "eu-central-1"
  environment          = "test"
  kubernetes_version   = "1.35"
  admin_principal_arns = ["arn:aws:iam::111122223333:role/TestAdmin"]
  public_access_cidrs  = ["203.0.113.10/32"]
}
run "personal" {
  command = apply
  assert {
    condition     = length(aws_vpc.benchmark) == 1 && length(aws_subnet.private) == 2 && length(aws_subnet.public) == 2 && length(aws_nat_gateway.benchmark) == 1 && length(aws_vpc_endpoint.s3) == 1
    error_message = "Personal account must get its own two-AZ network and S3 gateway endpoint."
  }
  assert {
    condition     = aws_s3_bucket.benchmark.force_destroy == false && alltrue([for r in aws_ecr_repository.engine : r.force_delete == false])
    error_message = "Data deletion must require an explicit opt-in."
  }
  assert {
    condition     = aws_eks_cluster.benchmark.access_config[0].authentication_mode == "API" && !aws_eks_cluster.benchmark.access_config[0].bootstrap_cluster_creator_admin_permissions && length(aws_eks_access_entry.admin) == 1
    error_message = "Admin access must use explicit IAM access entries."
  }
  assert {
    condition     = jsondecode(aws_iam_role.pod["benchmark"].assume_role_policy).Statement[0].Condition.StringEquals["oidc.eks.eu-central-1.amazonaws.com/id/TEST:sub"] == "system:serviceaccount:spark-bench:spark-bench"
    error_message = "Workload role must trust only its exact service account."
  }
  assert {
    condition     = output.connection.benchmark_properties["benchmark.repetitions"] == "2" && output.connection.benchmark_properties["validation.enabled"] == "false" && output.connection.image_platform == "linux/amd64"
    error_message = "Generated benchmark defaults must use two measurements and skip data verification."
  }
  assert {
    condition     = length(aws_ecr_repository.engine) == 3 && aws_eks_node_group.benchmark.scaling_config[0].desired_size == 2
    error_message = "Default engines and worker count must be provisioned."
  }
}
run "corporate_existing_network" {
  command = apply
  variables {
    environment                 = "corporate"
    existing_vpc_id             = "vpc-12345678"
    existing_private_subnet_ids = ["subnet-11111111", "subnet-22222222"]
    endpoint_public_access      = false
    public_access_cidrs         = []
    permissions_boundary_arn    = "arn:aws:iam::111122223333:policy/Boundary"
    bucket_kms_key_arn          = "arn:aws:kms:eu-central-1:111122223333:key/12345678-1234-1234-1234-123456789012"
    node_count                  = 3
    benchmark_properties        = { "spark.executor.instances" = "8" }
  }
  override_data {
    target = data.aws_subnet.existing["subnet-11111111"]
    values = { vpc_id = "vpc-12345678", availability_zone = "eu-central-1a" }
  }
  override_data {
    target = data.aws_subnet.existing["subnet-22222222"]
    values = { vpc_id = "vpc-12345678", availability_zone = "eu-central-1b" }
  }
  assert {
    condition     = length(aws_vpc.benchmark) == 0 && length(aws_nat_gateway.benchmark) == 0 && length(aws_route_table.private) == 0 && length(aws_vpc_endpoint.s3) == 0 && output.vpc_id == "vpc-12345678"
    error_message = "Corporate networking must be reused without creating or changing routes."
  }
  assert {
    condition     = alltrue([for r in aws_iam_role.pod : r.permissions_boundary == var.permissions_boundary_arn]) && aws_iam_role.node.permissions_boundary == var.permissions_boundary_arn && aws_iam_role.cluster.permissions_boundary == var.permissions_boundary_arn
    error_message = "Permissions boundaries must cover every created IAM role."
  }
  assert {
    condition     = !aws_eks_cluster.benchmark.vpc_config[0].endpoint_public_access && aws_eks_node_group.benchmark.scaling_config[0].desired_size == 3 && output.connection.benchmark_properties["spark.executor.instances"] == "8"
    error_message = "Corporate endpoint, workers and workload settings must be independent."
  }
}
run "test_specific_compute" {
  command = apply
  variables {
    test_name                 = "sort-large"
    instance_types            = ["r6i.4xlarge"]
    node_count                = 3
    node_disk_gib             = 500
    node_disk_iops            = 6000
    node_disk_throughput_mib  = 500
    benchmark_properties      = { "spark.executor.instances" = "2", "spark.executor.cores" = "3" }
    test_benchmark_properties = { "spark.executor.instances" = "6" }
  }
  assert {
    condition     = aws_eks_node_group.benchmark.instance_types == tolist(["r6i.4xlarge"]) && output.connection.compute.node_count == 3 && output.connection.test_name == "sort-large"
    error_message = "EC2 hardware and test provenance must follow the test overlay."
  }
  assert {
    condition     = one(aws_launch_template.node.block_device_mappings).ebs[0].volume_size == 500 && one(aws_launch_template.node.block_device_mappings).ebs[0].iops == 6000 && one(aws_launch_template.node.block_device_mappings).ebs[0].throughput == 500
    error_message = "EBS settings must be applied to the worker launch template, not just output metadata."
  }
  assert {
    condition     = output.connection.benchmark_properties["spark.executor.instances"] == "6" && output.connection.benchmark_properties["spark.executor.cores"] == "3"
    error_message = "Test benchmark settings must override account values without dropping other account settings."
  }
}
run "reject_open_api" {
  command = plan
  variables { public_access_cidrs = ["0.0.0.0/0"] }
  expect_failures = [var.public_access_cidrs]
}
run "reject_missing_api_allowlist" {
  command = plan
  variables { public_access_cidrs = [] }
  expect_failures = [aws_eks_cluster.benchmark]
}
run "reject_sts_session_principal" {
  command = plan
  variables { admin_principal_arns = ["arn:aws:sts::111122223333:assumed-role/Administrator/session"] }
  expect_failures = [var.admin_principal_arns]
}

run "reject_wrong_account" {
  command = plan
  variables { account_id = "444455556666" }
  expect_failures = [aws_eks_cluster.benchmark]
}
run "reject_insufficient_gp3_iops" {
  command = plan
  variables { node_disk_iops = 1000 }
  expect_failures = [var.node_disk_iops]
}
run "quanton_first_engine" {
  command = apply
  variables { enabled_engines = ["quanton"] }
  assert {
    condition     = output.connection.quanton.enabled && output.connection.quanton.chart_version == "2.0.7" && !output.connection.quanton.ai_agent_enabled
    error_message = "Quanton must be selectable with a pinned chart and optional AI agent disabled."
  }
  assert {
    condition     = keys(aws_ecr_repository.engine) == ["spark-bench/oss"] && output.connection.enabled_engines == tolist(["oss", "quanton"])
    error_message = "Vendor images must not get fake ECR repositories; OSS/control must remain available."
  }
  assert {
    condition     = alltrue([for s in aws_subnet.private : endswith(s.cidr_block, "/20")]) && length(aws_vpc_endpoint.s3) == 1
    error_message = "Quanton worker subnets should have pod address headroom and use the S3 gateway endpoint."
  }
  assert {
    condition     = jsondecode(aws_iam_role.pod["benchmark"].assume_role_policy).Statement[0].Condition.StringEquals["oidc.eks.eu-central-1.amazonaws.com/id/TEST:sub"] == "system:serviceaccount:spark-bench:spark-bench"
    error_message = "Quanton must use the existing scoped benchmark service account, not a default or controller identity."
  }
}
run "quanton_with_comet" {
  command = apply
  variables { enabled_engines = ["quanton", "comet"] }
  assert {
    condition     = output.connection.quanton.enabled && toset(keys(aws_ecr_repository.engine)) == toset(["spark-bench/oss", "spark-bench/comet"])
    error_message = "Several engines must share the cluster without trying to build Quanton's vendor image."
  }
}

run "r8id_engine_comparison" {
  command = apply
  variables {
    enabled_engines    = ["oss", "comet", "quanton"]
    instance_types     = ["r8id.4xlarge"]
    node_count         = 5
    node_local_storage = true
  }
  assert {
    condition     = aws_eks_node_group.benchmark.scaling_config[0].desired_size == 5 && aws_eks_node_group.benchmark.scaling_config[0].min_size == 5 && aws_eks_node_group.benchmark.scaling_config[0].max_size == 5 && aws_eks_node_group.benchmark.instance_types == tolist(["r8id.4xlarge"])
    error_message = "Current comparison must have exactly five r8id.4xlarge workers."
  }
  assert {
    condition     = output.connection.quanton.enabled && output.connection.enabled_engines == tolist(["comet", "oss", "quanton"])
    error_message = "Current comparison must enable only OSS, Comet and Quanton."
  }
  assert {
    condition     = strcontains(base64decode(aws_launch_template.node.user_data), "application/node.eks.aws") && strcontains(base64decode(aws_launch_template.node.user_data), "RAID0") && output.connection.compute.local_storage
    error_message = "Full R8id benchmark must configure local instance-store scratch through nodeadm."
  }

}

run "r8id_single_node_smoke" {
  command = apply
  variables {
    enabled_engines = ["oss", "comet", "quanton"]
    instance_types  = ["r8id.xlarge"]
    node_count      = 1
  }
  assert {
    condition     = aws_eks_node_group.benchmark.scaling_config[0].desired_size == 1 && aws_eks_node_group.benchmark.scaling_config[0].min_size == 1 && aws_eks_node_group.benchmark.scaling_config[0].max_size == 1 && aws_eks_node_group.benchmark.instance_types == tolist(["r8id.xlarge"])
    error_message = "Smoke cluster must have exactly one worker, without autoscaling above one."
  }
  assert {
    condition     = output.connection.quanton.enabled && output.connection.enabled_engines == tolist(["comet", "oss", "quanton"])
    error_message = "Smoke must support OSS, Comet and the Quanton operator."
  }
}

run "glue_catalog" {
  command = apply
  assert {
    condition     = length(aws_glue_catalog_database.benchmark) == 1 && aws_glue_catalog_database.benchmark[0].name == "spark_bench_test" && aws_glue_catalog_database.benchmark[0].location_uri == "s3://spark-bench-test/warehouse/spark_bench_test"
    error_message = "Glue database must be environment-scoped and use the benchmark S3 prefix."
  }
  assert {
    condition     = output.connection.catalog.backend == "glue" && output.connection.catalog.warehouse == "111122223333" && output.connection.catalog.uri == "https://glue.eu-central-1.amazonaws.com/iceberg"
    error_message = "Glue REST must use the target account ID and regional endpoint."
  }
  assert {
    condition     = jsondecode(aws_iam_role_policy.benchmark_glue[0].policy).Statement[2].Resource == ["arn:aws:glue:eu-central-1:111122223333:catalog", "arn:aws:glue:eu-central-1:111122223333:database/spark_bench_test", "arn:aws:glue:eu-central-1:111122223333:table/spark_bench_test/*"]
    error_message = "Glue table access must be scoped to the benchmark database."
  }
}
run "optional_rest_fixture" {
  command = apply
  variables { catalog_backend = "rest-fixture" }
  assert {
    condition     = length(aws_glue_catalog_database.benchmark) == 0 && length(aws_iam_role_policy.benchmark_glue) == 0
    error_message = "REST fixture must not create a Glue database or grant Glue access."
  }
}

run "single_az_workers_default" {
  command = apply
  assert {
    condition     = aws_eks_node_group.benchmark.subnet_ids == toset([aws_subnet.private[0].id]) && output.connection.compute.worker_availability_zone == "eu-central-1a" && length(aws_eks_cluster.benchmark.vpc_config[0].subnet_ids) == 2
    error_message = "Workers must use one AZ while EKS control-plane networking spans two AZs."
  }
}
run "single_az_workers_override" {
  command = apply
  variables { worker_availability_zone = "eu-central-1b" }
  assert {
    condition     = aws_eks_node_group.benchmark.subnet_ids == toset([aws_subnet.private[1].id]) && output.connection.compute.worker_availability_zone == "eu-central-1b"
    error_message = "An explicit worker AZ must constrain the entire worker group."
  }
}
run "reject_worker_az_without_subnet" {
  command = plan
  variables { worker_availability_zone = "eu-central-1z" }
  expect_failures = [aws_eks_node_group.benchmark]
}

run "network_weighting_vpc" {
  command = apply
  variables {
    instance_types           = ["r8id.4xlarge"]
    node_bandwidth_weighting = "vpc-1"
    node_update_strategy     = "MINIMAL"
  }
  assert {
    condition     = aws_launch_template.node.network_performance_options[0].bandwidth_weighting == "vpc-1" && output.connection.compute.node_bandwidth_weighting == "vpc-1" && aws_eks_node_group.benchmark.update_config[0].update_strategy == "MINIMAL"
    error_message = "Network experiment must enable VPC weighting and avoid quota-consuming surge workers."
  }
}
run "network_weighting_default" {
  command = apply
  assert {
    condition     = length(aws_launch_template.node.network_performance_options) == 0 && output.connection.compute.node_bandwidth_weighting == "default"
    error_message = "Default weighting must preserve the existing launch-template configuration."
  }
}
run "reject_invalid_network_weighting" {
  command = plan
  variables { node_bandwidth_weighting = "fastest" }
  expect_failures = [var.node_bandwidth_weighting]
}

run "s3_request_metrics_opt_in" {
  command = plan
  variables { s3_request_metrics_enabled = true }
  assert {
    condition     = length(aws_s3_bucket_metric.requests) == 1 && aws_s3_bucket_metric.requests[0].name == "benchmark-warehouse" && aws_s3_bucket_metric.requests[0].filter[0].prefix == "warehouse/"
    error_message = "Opt-in request metrics must scope the benchmark warehouse prefix."
  }
}
