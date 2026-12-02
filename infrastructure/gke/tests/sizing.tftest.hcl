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
