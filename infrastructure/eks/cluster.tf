resource "aws_cloudwatch_log_group" "cluster" {
  name              = "/aws/eks/${local.name}/cluster"
  retention_in_days = var.log_retention_days
}
resource "aws_eks_cluster" "benchmark" {
  name                      = local.name
  role_arn                  = aws_iam_role.cluster.arn
  version                   = var.kubernetes_version
  enabled_cluster_log_types = ["api", "audit", "authenticator", "controllerManager", "scheduler"]
  access_config {
    authentication_mode                         = "API"
    bootstrap_cluster_creator_admin_permissions = false
  }
  upgrade_policy { support_type = "STANDARD" }
  vpc_config {
    subnet_ids              = local.subnet_ids
    endpoint_private_access = true
    endpoint_public_access  = var.endpoint_public_access
    public_access_cidrs     = var.endpoint_public_access ? var.public_access_cidrs : null
  }
  lifecycle {
    precondition {
      condition     = data.aws_caller_identity.current.account_id == var.account_id
      error_message = "AWS credentials resolve to a different account than account_id."
    }
    precondition {
      condition     = !var.endpoint_public_access || length(var.public_access_cidrs) > 0
      error_message = "Public API access needs an explicit CIDR allowlist."
    }
    precondition {
      condition     = local.create_vpc ? length(var.existing_private_subnet_ids) == 0 : length(var.existing_private_subnet_ids) >= 2
      error_message = "Provide existing_vpc_id with at least two existing private subnets, or neither."
    }
    precondition {
      condition     = alltrue([for s in data.aws_subnet.existing : s.vpc_id == var.existing_vpc_id]) && (local.create_vpc || length(toset([for s in data.aws_subnet.existing : s.availability_zone])) >= 2)
      error_message = "Existing subnets must belong to existing_vpc_id and span at least two availability zones."
    }
  }
  depends_on = [aws_iam_role_policy_attachment.cluster, aws_cloudwatch_log_group.cluster]
}
resource "aws_eks_access_entry" "admin" {
  for_each      = var.admin_principal_arns
  cluster_name  = aws_eks_cluster.benchmark.name
  principal_arn = each.value
  type          = "STANDARD"
}
resource "aws_eks_access_policy_association" "admin" {
  for_each      = aws_eks_access_entry.admin
  cluster_name  = aws_eks_cluster.benchmark.name
  principal_arn = each.value.principal_arn
  policy_arn    = "arn:${local.partition}:eks::aws:cluster-access-policy/AmazonEKSClusterAdminPolicy"
  access_scope { type = "cluster" }
}
resource "aws_launch_template" "node" {
  name_prefix            = "${local.name}-"
  update_default_version = true
  # EKS merges its cluster bootstrap configuration into this partial AL2023 NodeConfig.
  user_data = var.node_local_storage ? base64encode(<<-USERDATA
    MIME-Version: 1.0
    Content-Type: multipart/mixed; boundary="SPARKBENCH"

    --SPARKBENCH
    Content-Type: application/node.eks.aws

    ${yamlencode({ apiVersion = "node.eks.aws/v1alpha1", kind = "NodeConfig", spec = { instance = { localStorage = { strategy = "RAID0" } } } })}
    --SPARKBENCH--
  USERDATA
  ) : null
  vpc_security_group_ids = [aws_eks_cluster.benchmark.vpc_config[0].cluster_security_group_id]
  dynamic "network_performance_options" {
    for_each = var.node_bandwidth_weighting == "default" ? [] : [var.node_bandwidth_weighting]
    content { bandwidth_weighting = network_performance_options.value }
  }
  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required"
    http_put_response_hop_limit = 1
  }
  block_device_mappings {
    device_name = "/dev/xvda"
    ebs {
      volume_size           = var.node_disk_gib
      volume_type           = var.node_disk_type
      iops                  = var.node_disk_iops
      throughput            = var.node_disk_type == "gp3" ? var.node_disk_throughput_mib : null
      encrypted             = true
      delete_on_termination = true
    }
  }
  tag_specifications {
    resource_type = "volume"
    tags          = merge(var.tags, { Project = "spark-engine-benchmarks", Environment = var.environment, Test = var.test_name, ManagedBy = "terraform" })
  }
  tag_specifications {
    resource_type = "instance"
    tags          = merge(var.tags, { Name = local.name, Project = "spark-engine-benchmarks", Environment = var.environment, Test = var.test_name, ManagedBy = "terraform" })
  }
}
# CNI must be installed with its own IRSA role before workers bootstrap.
data "aws_eks_addon_version" "compatible" {
  for_each           = toset(["vpc-cni", "kube-proxy", "coredns", "aws-ebs-csi-driver", "metrics-server"])
  addon_name         = each.value
  kubernetes_version = var.kubernetes_version
  most_recent        = false
}
resource "aws_eks_addon" "cni" {
  cluster_name                = aws_eks_cluster.benchmark.name
  addon_name                  = "vpc-cni"
  addon_version               = lookup(var.addon_versions, "vpc-cni", data.aws_eks_addon_version.compatible["vpc-cni"].version)
  service_account_role_arn    = aws_iam_role.pod["cni"].arn
  resolve_conflicts_on_create = "OVERWRITE"
  resolve_conflicts_on_update = "PRESERVE"
  depends_on                  = [aws_iam_role_policy_attachment.cni]
}
resource "aws_eks_node_group" "benchmark" {
  cluster_name    = aws_eks_cluster.benchmark.name
  node_group_name = "benchmark"
  node_role_arn   = aws_iam_role.node.arn
  subnet_ids      = local.worker_subnet_ids
  lifecycle {
    precondition {
      condition     = length(local.worker_subnet_ids) > 0
      error_message = "The worker AZ must match at least one configured private subnet. All benchmark workers must be in a single AZ."
    }
  }
  instance_types = var.instance_types
  capacity_type  = var.capacity_type
  ami_type       = var.node_architecture == "arm64" ? "AL2023_ARM_64_STANDARD" : "AL2023_x86_64_STANDARD"
  version        = var.kubernetes_version
  scaling_config {
    desired_size = var.node_count
    min_size     = var.node_count
    max_size     = var.node_count
  }
  update_config {
    max_unavailable = 1
    update_strategy = var.node_update_strategy
  }
  launch_template {
    id      = aws_launch_template.node.id
    version = aws_launch_template.node.latest_version
  }
  depends_on = [aws_iam_role_policy_attachment.node, aws_eks_addon.cni, aws_route.nat, aws_route_table_association.private]
}
resource "aws_eks_addon" "runtime" {
  for_each                    = toset(["kube-proxy", "coredns", "aws-ebs-csi-driver", "metrics-server"])
  cluster_name                = aws_eks_cluster.benchmark.name
  addon_name                  = each.value
  addon_version               = lookup(var.addon_versions, each.value, data.aws_eks_addon_version.compatible[each.value].version)
  service_account_role_arn    = each.value == "aws-ebs-csi-driver" ? aws_iam_role.pod["ebs"].arn : null
  resolve_conflicts_on_create = "OVERWRITE"
  resolve_conflicts_on_update = "PRESERVE"
  depends_on                  = [aws_eks_node_group.benchmark, aws_iam_role_policy_attachment.ebs]
}
