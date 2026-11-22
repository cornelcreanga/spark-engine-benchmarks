mock_provider "aws" {}
variables {
  region       = "eu-central-1"
  account_id   = "111122223333"
  cluster_name = "test"
  nodes = {
    worker-a = { instance_id = "i-0123456789abcdef0", az = "eu-central-1a" }
    worker-b = { instance_id = "i-0123456789abcdef1", az = "eu-central-1a" }
  }
}
run "two_scratch_disks_per_existing_worker" {
  command = plan
  assert {
    condition     = length(aws_ebs_volume.scratch) == 4 && length(aws_volume_attachment.scratch) == 4
    error_message = "Two workers need four independently managed scratch volumes and attachments."
  }
  assert {
    condition     = alltrue([for v in aws_ebs_volume.scratch : v.type == "gp3" && v.size == 250 && v.iops == 3000 && v.throughput == 500 && v.encrypted && v.availability_zone == "eu-central-1a"])
    error_message = "Scratch volumes must match the requested encrypted gp3 configuration in the worker AZ."
  }
  assert {
    condition     = alltrue([for k, a in aws_volume_attachment.scratch : contains(["/dev/sdf", "/dev/sdg"], a.device_name) && !a.force_detach])
    error_message = "Attach data devices only; do not replace the root disk or force detachment."
  }
}
run "reject_throughput_above_iops_ratio" {
  command = plan
  variables { throughput_mib = 1000 }
  expect_failures = [var.throughput_mib]
}
run "reject_too_many_devices" {
  command = plan
  variables { disks_per_node = 11 }
  expect_failures = [var.disks_per_node]
}
