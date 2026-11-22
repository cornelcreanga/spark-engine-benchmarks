variable "account_id" {
  type        = string
  description = "Expected target account; provider rejects credentials for another account."
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "account_id must contain 12 digits."
  }
}
variable "region" { type = string }
variable "environment" {
  type = string
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,19}$", var.environment))
    error_message = "Use a short lowercase environment name, e.g. personal or corporate."
  }
}
variable "name" {
  type    = string
  default = "spark-bench"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,19}$", var.name))
    error_message = "name must be a lowercase name of at most 20 characters."
  }
}
variable "assume_role_arn" {
  type        = string
  default     = null
  description = "Optional corporate provisioning role. Credentials come from AWS_PROFILE or the standard chain."
}
variable "permissions_boundary_arn" {
  type    = string
  default = null
}
variable "tags" {
  type    = map(string)
  default = {}
}
variable "kubernetes_version" {
  type        = string
  description = "Explicit EKS minor version supported in the selected region."
  validation {
    condition     = can(regex("^1\\.[0-9]+$", var.kubernetes_version))
    error_message = "Use an explicit minor version, e.g. 1.35."
  }
}
variable "admin_principal_arns" {
  type        = set(string)
  description = "Stable IAM role/user ARNs for EKS cluster administration; not STS session ARNs. Include the role used by bootstrap."
  validation {
    condition     = length(var.admin_principal_arns) > 0 && alltrue([for arn in var.admin_principal_arns : can(regex("^arn:[^:]+:iam::[0-9]{12}:(role|user)/.+$", arn))])
    error_message = "Provide at least one IAM role or user ARN, not an assumed-role session ARN."
  }
}
variable "endpoint_public_access" {
  type    = bool
  default = true
}
variable "public_access_cidrs" {
  type        = list(string)
  default     = []
  description = "Explicit API allowlist, normally your public IP/32. Required when public access is enabled."
  validation {
    condition     = alltrue([for c in var.public_access_cidrs : try(cidrnetmask(c) != "0.0.0.0", false)])
    error_message = "Use IPv4 CIDRs; unrestricted 0.0.0.0/0 is not allowed."
  }
}
variable "existing_vpc_id" {
  type    = string
  default = null
}
variable "existing_private_subnet_ids" {
  type    = list(string)
  default = []
}
variable "vpc_cidr" {
  type    = string
  default = "10.80.0.0/16"
}
variable "availability_zones" {
  type    = list(string)
  default = []
  validation {
    condition     = length(var.availability_zones) == 0 || (length(var.availability_zones) == 2 && length(toset(var.availability_zones)) == 2)
    error_message = "Set exactly two distinct availability zones, or let AWS select two."
  }
}
variable "instance_types" {
  type    = list(string)
  default = ["m6i.2xlarge"]
  validation {
    condition     = length(var.instance_types) > 0
    error_message = "Provide at least one EC2 instance type compatible with node_architecture."
  }
}
variable "node_bandwidth_weighting" {
  type        = string
  default     = "default"
  description = "EC2 network/EBS weighting for supported worker types: default, vpc-1 or ebs-1."
  validation {
    condition     = contains(["default", "vpc-1", "ebs-1"], var.node_bandwidth_weighting)
    error_message = "node_bandwidth_weighting must be default, vpc-1 or ebs-1."
  }
}
variable "node_update_strategy" {
  type        = string
  default     = "DEFAULT"
  description = "MINIMAL replaces old workers before launching replacements, avoiding surge vCPU quota."
  validation {
    condition     = contains(["DEFAULT", "MINIMAL"], var.node_update_strategy)
    error_message = "node_update_strategy must be DEFAULT or MINIMAL."
  }
}
variable "node_architecture" {
  type    = string
  default = "amd64"
  validation {
    condition     = contains(["amd64", "arm64"], var.node_architecture)
    error_message = "node_architecture must be amd64 or arm64. Gluten requires amd64."
  }
}
variable "node_count" {
  type    = number
  default = 2
  validation {
    condition     = var.node_count >= 1 && floor(var.node_count) == var.node_count
    error_message = "node_count must be a positive integer."
  }
}
variable "node_disk_gib" {
  type    = number
  default = 100
  validation {
    condition     = var.node_disk_gib >= 20 && floor(var.node_disk_gib) == var.node_disk_gib
    error_message = "Worker EBS size must be an integer of at least 20 GiB."
  }
}
variable "node_disk_type" {
  type    = string
  default = "gp3"
  validation {
    condition     = contains(["gp3", "io2"], var.node_disk_type)
    error_message = "Use gp3 or io2 for the encrypted worker root/scratch volume."
  }
}
variable "node_disk_iops" {
  type    = number
  default = 3000
  validation {
    condition     = floor(var.node_disk_iops) == var.node_disk_iops && var.node_disk_iops >= (var.node_disk_type == "gp3" ? 3000 : 100)
    error_message = "IOPS must be an integer: at least 3000 for gp3 or 100 for io2."
  }
}
variable "node_disk_throughput_mib" {
  type        = number
  default     = 125
  description = "Provisioned MiB/s for gp3; io2 throughput is determined by IOPS and EC2 limits."
  validation {
    condition     = var.node_disk_type != "gp3" || (var.node_disk_throughput_mib >= 125 && floor(var.node_disk_throughput_mib) == var.node_disk_throughput_mib)
    error_message = "gp3 throughput must be an integer of at least 125 MiB/s."
  }
}
variable "test_name" {
  type    = string
  default = "baseline"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,39}$", var.test_name))
    error_message = "test_name must be a short lowercase test label."
  }
}
variable "test_benchmark_properties" {
  type        = map(string)
  default     = {}
  description = "Test-specific overrides merged after the account's benchmark_properties."
  validation {
    condition     = alltrue([for k, v in var.test_benchmark_properties : can(regex("^(dataset|spark|benchmark|compaction|validation)\\.[A-Za-z0-9_.-]+$", k)) && !strcontains(v, "\n") && !strcontains(v, "\r")])
    error_message = "Use single-line benchmark property overrides."
  }
}
variable "capacity_type" {
  type    = string
  default = "ON_DEMAND"
  validation {
    condition     = contains(["ON_DEMAND", "SPOT"], var.capacity_type)
    error_message = "capacity_type must be ON_DEMAND or SPOT."
  }
}
variable "addon_versions" {
  type        = map(string)
  default     = {}
  description = "Optional exact versions for vpc-cni, kube-proxy, coredns, aws-ebs-csi-driver and metrics-server. Otherwise use AWS's compatible default."
  validation {
    condition     = alltrue([for k in keys(var.addon_versions) : contains(["vpc-cni", "kube-proxy", "coredns", "aws-ebs-csi-driver", "metrics-server"], k)])
    error_message = "Unrecognized add-on name."
  }
}
variable "namespace" {
  type    = string
  default = "spark-bench"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,62}$", var.namespace))
    error_message = "namespace must be a Kubernetes DNS label."
  }
}
variable "bucket_name" {
  type    = string
  default = null
}
variable "bucket_kms_key_arn" {
  type        = string
  default     = null
  description = "Optional existing customer KMS key; its key policy must permit the benchmark role. Default is SSE-S3."
}
variable "force_destroy_data" {
  type        = bool
  default     = false
  description = "Explicit opt-in to delete nonempty benchmark S3 bucket and ECR images on destroy."
}
variable "ecr_repository_names" {
  type        = set(string)
  default     = null
  description = "Optional explicit ECR repository set; otherwise derive OSS/control plus selected non-vendor engines. Quanton images are supplied by Onehouse."
}
variable "log_retention_days" {
  type    = number
  default = 7
}
variable "benchmark_properties" {
  type        = map(string)
  default     = {}
  description = "Per-environment workload/executor overrides rendered into config/local/<environment>-eks.properties."
  validation {
    condition     = alltrue([for k, v in var.benchmark_properties : can(regex("^(dataset|spark|benchmark|compaction|validation)\\.[A-Za-z0-9_.-]+$", k)) && !strcontains(v, "\n") && !strcontains(v, "\r")])
    error_message = "Use single-line dataset.*, spark.*, benchmark.*, compaction.* or validation.* properties."
  }
}
variable "enabled_engines" {
  type        = set(string)
  default     = ["oss", "comet", "gluten"]
  description = "Engines prepared on this cluster. OSS is always available for input generation and restoration."
  validation {
    condition     = length(var.enabled_engines) > 0 && alltrue([for e in var.enabled_engines : contains(["oss", "comet", "gluten", "quanton"], e)])
    error_message = "Choose at least one of oss, comet, gluten or quanton."
  }
}
variable "quanton_chart_version" {
  type    = string
  default = "2.0.7"
  validation {
    condition     = can(regex("^[0-9]+\\.[0-9]+\\.[0-9]+$", var.quanton_chart_version))
    error_message = "Pin an explicit Quanton Helm chart version."
  }
}
variable "quanton_operator_namespace" {
  type    = string
  default = "quanton-operator"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,62}$", var.quanton_operator_namespace)) && var.quanton_operator_namespace != var.namespace && var.quanton_operator_namespace != "spark-operator"
    error_message = "Use a separate DNS-label namespace for the Quanton operator."
  }
}
variable "quanton_ai_agent_enabled" {
  type        = bool
  default     = false
  description = "Keep the optional vendor AI agent disabled for benchmark infrastructure unless explicitly requested."
}
variable "private_subnet_newbits" {
  type        = number
  default     = 4
  description = "New private-subnet prefix bits relative to vpc_cidr: /16 + 4 = /20. Ignored for existing VPCs."
  validation {
    condition     = var.private_subnet_newbits >= 2 && var.private_subnet_newbits < 8 && floor(var.private_subnet_newbits) == var.private_subnet_newbits
    error_message = "Choose an integer from 2 to 7 so private subnets do not overlap the public subnets."
  }
}

variable "catalog_backend" {
  type        = string
  default     = "glue"
  description = "Iceberg catalog: AWS Glue Data Catalog or the optional in-cluster REST fixture."
  validation {
    condition     = contains(["glue", "rest-fixture"], var.catalog_backend)
    error_message = "catalog_backend must be glue or rest-fixture."
  }
}
variable "glue_database_name" {
  type        = string
  default     = null
  description = "Optional Glue database name; default is isolated by infrastructure environment."
  validation {
    condition     = var.glue_database_name == null ? true : can(regex("^[a-z][a-z0-9_]*$", var.glue_database_name))
    error_message = "Use a lowercase single-level Glue database name."
  }
}

variable "node_local_storage" {
  type        = bool
  default     = false
  description = "Use AL2023 nodeadm RAID0 instance-store storage for kubelet/containerd and Spark emptyDir shuffle/spill. Durable data stays in S3. Requires an instance type with local disks."
}

variable "s3_request_metrics_enabled" {
  type        = bool
  default     = false
  description = "Enable paid S3 request/latency/error CloudWatch metrics for the benchmark warehouse prefix; prospective, best effort."
}

variable "worker_availability_zone" {
  type        = string
  default     = null
  description = "All benchmark workers use this one AZ. Default: first private subnet's AZ (the NAT gateway's AZ for a new VPC). EKS control-plane subnets still span two AZs."
}
