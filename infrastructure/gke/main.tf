terraform {
  required_version = ">= 1.10, < 2.0"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 7.0" }
  }
}
variable "project_id" { type = string }
variable "region" { type = string }
variable "zone" { type = string }
variable "name" { type = string }
variable "bucket_name" { type = string }
variable "admin_cidr" { type = string }
variable "node_count" {
  type    = number
  default = 5
  validation {
    condition     = var.node_count >= 1 && var.node_count <= 5 && floor(var.node_count) == var.node_count
    error_message = "Use one to five fixed workers."
  }
}
variable "machine_type" {
  type    = string
  default = "c4-highmem-16-lssd"
  validation {
    condition     = contains(["c4-highmem-16-lssd", "c4n-highmem-16-lssd", "c4n-highmem-24-lssd", "c4a-standard-32-lssd", "c4a-highmem-16-lssd"], var.machine_type)
    error_message = "Select a supported benchmark C4/C4N/C4A Local SSD shape."
  }
}
variable "kubernetes_version" {
  type    = string
  default = null
}
variable "release_channel" {
  type    = string
  default = "REGULAR"
}
variable "network_tier" {
  type    = string
  default = "TIER_UNSPECIFIED"
  validation {
    condition     = contains(["TIER_UNSPECIFIED", "TIER_1"], var.network_tier)
    error_message = "Select TIER_UNSPECIFIED or TIER_1."
  }
}
locals { local_ssds = var.machine_type == "c4a-standard-32-lssd" ? 6 : (contains(["c4n-highmem-24-lssd", "c4a-highmem-16-lssd"], var.machine_type) ? 4 : 2) }
variable "allow_cluster_deletion" {
  type        = bool
  default     = false
  description = "Enable only for a separately reviewed compute teardown."
}
provider "google" {
  project               = var.project_id
  region                = var.region
  zone                  = var.zone
  billing_project       = var.project_id
  user_project_override = true
}
resource "google_project_service" "api" {
  for_each           = toset(["cloudresourcemanager.googleapis.com", "compute.googleapis.com", "container.googleapis.com", "iam.googleapis.com", "iamcredentials.googleapis.com", "artifactregistry.googleapis.com", "storage.googleapis.com"])
  service            = each.value
  disable_on_destroy = false
}
resource "google_compute_network" "benchmark" {
  name                    = var.name
  auto_create_subnetworks = false
  depends_on              = [google_project_service.api]
}
resource "google_compute_subnetwork" "benchmark" {
  name                     = var.name
  region                   = var.region
  network                  = google_compute_network.benchmark.id
  ip_cidr_range            = "10.90.0.0/20"
  private_ip_google_access = true
  secondary_ip_range {
    range_name    = "pods"
    ip_cidr_range = "10.92.0.0/16"
  }
  secondary_ip_range {
    range_name    = "services"
    ip_cidr_range = "10.94.0.0/20"
  }
}
resource "google_compute_router" "benchmark" {
  name    = var.name
  region  = var.region
  network = google_compute_network.benchmark.id
}
resource "google_compute_router_nat" "benchmark" {
  name                               = var.name
  router                             = google_compute_router.benchmark.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
  min_ports_per_vm                   = 4096
  max_ports_per_vm                   = 65536
  enable_dynamic_port_allocation     = true
  log_config {
    enable = true
    filter = "ERRORS_ONLY"
  }
}
resource "google_service_account" "nodes" {
  account_id   = "${var.name}-nodes"
  display_name = "Benchmark GKE nodes"
  depends_on   = [google_project_service.api]
}
resource "google_project_iam_member" "nodes" {
  project = var.project_id
  role    = "roles/container.defaultNodeServiceAccount"
  member  = "serviceAccount:${google_service_account.nodes.email}"
}
resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = var.name
  format        = "DOCKER"
  depends_on    = [google_project_service.api]
  lifecycle { prevent_destroy = true }
}
resource "google_artifact_registry_repository_iam_member" "reader" {
  location   = var.region
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:${google_service_account.nodes.email}"
}
resource "google_service_account" "workload" {
  account_id   = "${var.name}-jobs"
  display_name = "Spark and Iceberg benchmark workload"
  depends_on   = [google_project_service.api]
}
resource "google_service_account_iam_member" "workload" {
  service_account_id = google_service_account.workload.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project_id}.svc.id.goog[spark-bench/spark-bench]"
  depends_on         = [google_container_cluster.benchmark]
}
resource "google_storage_bucket" "data" {
  name                        = var.bucket_name
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false
  depends_on                  = [google_project_service.api]
  lifecycle { prevent_destroy = true }
}
resource "google_storage_bucket_iam_member" "data" {
  bucket = google_storage_bucket.data.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.workload.email}"
}
resource "google_compute_disk" "catalog" {
  name       = "${var.name}-catalog"
  zone       = var.zone
  type       = "hyperdisk-balanced"
  size       = 10
  depends_on = [google_project_service.api]
  lifecycle { prevent_destroy = true }
}
resource "google_container_cluster" "benchmark" {
  name     = var.name
  location = var.zone

  deletion_protection      = !var.allow_cluster_deletion
  remove_default_node_pool = true
  initial_node_count       = 1
  network                  = google_compute_network.benchmark.id
  subnetwork               = google_compute_subnetwork.benchmark.id
  networking_mode          = "VPC_NATIVE"
  min_master_version       = var.kubernetes_version
  release_channel { channel = var.release_channel }
  ip_allocation_policy {
    cluster_secondary_range_name  = "pods"
    services_secondary_range_name = "services"
  }
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.19.0.0/28"
  }
  master_authorized_networks_config {
    cidr_blocks {
      cidr_block   = var.admin_cidr
      display_name = "Benchmark workstation"
    }
  }
  workload_identity_config { workload_pool = "${var.project_id}.svc.id.goog" }
  node_config {
    machine_type    = "e2-standard-2"
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
  }
  logging_config { enable_components = ["SYSTEM_COMPONENTS"] }
  monitoring_config { enable_components = ["SYSTEM_COMPONENTS"] }
  depends_on = [google_project_iam_member.nodes, google_compute_router_nat.benchmark]
  # The removed bootstrap pool is not the separately managed worker pool. GKE can
  # reflect worker SSD settings into this bootstrap-only node_config on refresh.
  lifecycle { ignore_changes = [node_config, initial_node_count] }

}
resource "google_container_node_pool" "benchmark" {
  name           = "benchmark"
  location       = var.zone
  node_locations = [var.zone]
  cluster        = google_container_cluster.benchmark.name
  node_count     = var.node_count
  version        = var.kubernetes_version
  network_config {
    network_performance_config { total_egress_bandwidth_tier = var.network_tier }
  }
  management {
    auto_repair  = true
    auto_upgrade = true
  }
  upgrade_settings {
    max_surge       = 1
    max_unavailable = 0
  }
  node_config {
    machine_type    = var.machine_type
    disk_type       = "hyperdisk-balanced"
    disk_size_gb    = 100
    image_type      = "COS_CONTAINERD"
    service_account = google_service_account.nodes.email
    oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    workload_metadata_config { mode = "GKE_METADATA" }
    ephemeral_storage_local_ssd_config { local_ssd_count = local.local_ssds }
    gvnic { enabled = true }
    shielded_instance_config {
      enable_secure_boot          = true
      enable_integrity_monitoring = true
    }
    labels = { benchmark = var.name }
  }
  depends_on = [google_artifact_registry_repository_iam_member.reader]
}
output "connection" {
  value = {
    project                  = var.project_id
    region                   = var.region
    zone                     = var.zone
    cluster                  = google_container_cluster.benchmark.name
    context                  = "gke_${var.project_id}_${var.zone}_${var.name}"
    bucket                   = google_storage_bucket.data.name
    registry                 = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
    workload_service_account = google_service_account.workload.email
    catalog_disk             = google_compute_disk.catalog.name
    nodes                    = var.node_count
    machine_type             = var.machine_type
    network_tier             = var.network_tier
  }
}
