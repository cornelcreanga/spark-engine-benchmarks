terraform {
  required_version = ">= 1.10, < 2.0"
  required_providers {
    aws = { source = "hashicorp/aws", version = "~> 6.0" }
  }
}
variable "region" { type = string }
variable "account_id" { type = string }
variable "cluster_name" { type = string }
variable "nodes" {
  description = "Explicit existing worker instance IDs and AZs; rediscover after any worker replacement."
  type        = map(object({ instance_id = string, az = string }))
}
variable "disks_per_node" {
  type    = number
  default = 2
  validation {
    condition     = var.disks_per_node >= 1 && var.disks_per_node <= 10 && floor(var.disks_per_node) == var.disks_per_node
    error_message = "Use between one and ten data volumes per node."
  }
}
variable "disk_gib" {
  type    = number
  default = 250
  validation {
    condition     = var.disk_gib >= 1 && var.disk_gib <= 65536 && floor(var.disk_gib) == var.disk_gib
    error_message = "gp3 capacity must be an integer from 1 through 65536 GiB."
  }
}
variable "iops" {
  type    = number
  default = 3000
  validation {
    condition     = var.iops >= 3000 && var.iops <= 80000 && floor(var.iops) == var.iops && var.iops <= max(3000, var.disk_gib * 500)
    error_message = "gp3 IOPS must be 3000..80000 within the capacity ratio."
  }
}
variable "throughput_mib" {
  type    = number
  default = 500
  validation {
    condition     = var.throughput_mib >= 125 && var.throughput_mib <= 2000 && floor(var.throughput_mib) == var.throughput_mib && var.throughput_mib <= var.iops * 0.25
    error_message = "gp3 throughput must be 125..2000 MiB/s and no more than 0.25 MiB/s per IOPS."
  }
}
provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags {
    tags = { Project = "spark-engine-benchmarks", Cluster = var.cluster_name, Purpose = "ebs-shuffle-comparison", ManagedBy = "terraform" }
  }
}
locals {
  disks = merge([for node, info in var.nodes : {
    for index in range(var.disks_per_node) : "${node}-${index}" => merge(info, { node = node, index = index })
  }]...)
}
resource "aws_ebs_volume" "scratch" {
  for_each          = local.disks
  availability_zone = each.value.az
  type              = "gp3"
  size              = var.disk_gib
  iops              = var.iops
  throughput        = var.throughput_mib
  encrypted         = true
  tags              = { Name = "${var.cluster_name}-scratch-${each.key}" }
}
resource "aws_volume_attachment" "scratch" {
  for_each     = local.disks
  device_name  = "/dev/sd${substr("fghijklmnop", each.value.index, 1)}"
  volume_id    = aws_ebs_volume.scratch[each.key].id
  instance_id  = each.value.instance_id
  force_detach = false
}
output "mounts" {
  value = { for node, info in var.nodes : node => [for index in range(var.disks_per_node) : {
    volume_id = aws_ebs_volume.scratch["${node}-${index}"].id
    path      = "/mnt/benchmark-ebs/disk${index + 1}"
  }] }
}
