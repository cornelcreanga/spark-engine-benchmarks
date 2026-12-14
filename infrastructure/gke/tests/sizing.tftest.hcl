mock_provider "google" {}
variables {
  project_id  = "example-project"
  region      = "europe-west4"
  zone        = "europe-west4-a"
  name        = "sparkbench-query"
  bucket_name = "example-project-query-data"
  admin_cidr  = "192.0.2.1/32"
}
run "single_zone_full" {
  command = plan
  assert {
    condition     = google_container_cluster.benchmark.deletion_protection && google_container_cluster.benchmark.location == "europe-west4-a" && google_container_node_pool.benchmark.node_count == 5 && length(google_container_node_pool.benchmark.node_locations) == 1 && one(google_container_node_pool.benchmark.node_locations) == "europe-west4-a"
    error_message = "Full run must use five workers in one zone."
  }
  assert {
    condition     = google_container_node_pool.benchmark.node_config[0].machine_type == "c4-highmem-16-lssd" && google_container_node_pool.benchmark.node_config[0].ephemeral_storage_local_ssd_config[0].local_ssd_count == 2
    error_message = "Shuffle storage must be backed by the local SSD configuration."
  }
}
run "single_node_smoke" {
  command = plan
  variables { node_count = 1 }
  assert {
    condition     = google_container_node_pool.benchmark.node_count == 1
    error_message = "Smoke must fit one worker."
  }
}

run "two_c4n_workers" {
  command = plan
  variables {
    node_count         = 2
    machine_type       = "c4n-highmem-16-lssd"
    kubernetes_version = "1.37.3-gke.1094000"
    release_channel    = "RAPID"
  }
  assert {
    condition     = google_container_node_pool.benchmark.node_count == 2 && google_container_node_pool.benchmark.node_config[0].machine_type == "c4n-highmem-16-lssd" && google_container_node_pool.benchmark.node_config[0].ephemeral_storage_local_ssd_config[0].local_ssd_count == 2
    error_message = "C4N comparison needs two 16-vCPU workers with two local SSDs each."
  }
}

run "two_c4a_tier1_workers" {
  command = plan
  variables {
    node_count   = 2
    machine_type = "c4a-standard-32-lssd"
    network_tier = "TIER_1"
  }
  assert {
    condition     = google_container_node_pool.benchmark.node_config[0].ephemeral_storage_local_ssd_config[0].local_ssd_count == 6 && google_container_node_pool.benchmark.network_config[0].network_performance_config[0].total_egress_bandwidth_tier == "TIER_1"
    error_message = "C4A comparison requires six local SSDs and Tier_1 networking."
  }
}

run "two_matched_c4a16_workers" {
  command = plan
  variables {
    node_count   = 2
    machine_type = "c4a-highmem-16-lssd"
  }
  assert {
    condition     = google_container_node_pool.benchmark.node_count == 2 && google_container_node_pool.benchmark.node_config[0].machine_type == "c4a-highmem-16-lssd" && google_container_node_pool.benchmark.node_config[0].ephemeral_storage_local_ssd_config[0].local_ssd_count == 4 && google_container_node_pool.benchmark.network_config[0].network_performance_config[0].total_egress_bandwidth_tier == "TIER_UNSPECIFIED"
    error_message = "Matched ARM run requires two 16-vCPU highmem nodes, four SSDs and default networking."
  }
}
