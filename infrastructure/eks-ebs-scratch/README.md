Attach independently managed, encrypted gp3 scratch volumes to existing EKS workers without replacing them. Pass an explicit `nodes` map (Kubernetes node name -> instance_id, az). Defaults: two 250 GiB volumes, each 3,000 IOPS and 500 MiB/s. Review a saved Terraform plan before applying. State and account inputs belong in ignored local/build paths.

`scripts/infra/eks-ebs-mount.py` installs a host systemd mount service using only the output volume IDs. It refuses existing unrelated filesystems and mounts; only blank, explicitly selected EBS volumes can be formatted. Mounts are separate XFS filesystems. Spark's `spark-local-dir-*` hostPath volumes select them explicitly, leaving node NVMe runtime storage unchanged. Relabel nodes only after successful mount verification.

These volumes persist independently of EC2 termination and incur capacity/throughput charges until explicitly destroyed. A worker replacement requires rediscovery and reattachment; the benchmark node selector prevents unprepared replacements from silently using another scratch backend. Do not detach or destroy while applications are using these mounts.

## Optional feature, separate lifecycle

This module is intentionally retained as an optional storage experiment. The
standard EKS workflow does not attach these disks and continues to use the selected
node scratch backend. Do not apply this module as part of a first smoke test.

1. Stop benchmark writers. Discover the exact worker instance IDs and AZs, and copy
   `example.tfvars.example` to an ignored `*.tfvars` file with your node map.
2. Initialize this Terraform root, review a saved plan, then apply it explicitly.
3. Export its `mounts` output to ignored `build/`, then run the mount helper with
   `--mounts`, `--context` and `--output` (example below).
4. Inspect mount evidence and only schedule jobs on successfully labeled nodes.
5. Destroy these independent attachments/volumes after stopping their users. Removing
   the main EKS cluster alone is not a complete teardown for this module.

```bash
terraform -chdir=infrastructure/eks-ebs-scratch output -json mounts > build/ebs-mounts.json
python3 scripts/infra/eks-ebs-mount.py --mounts build/ebs-mounts.json \
  --context YOUR_CONTEXT --output build/ebs-mount-evidence
```

There is no automatically included EBS workload properties file. Configure your
ignored local workload overlay explicitly. For two disks, the required settings are:

```properties
spark.conf.spark.kubernetes.node.selector.benchmark-scratch=ebs
spark.conf.spark.local.dir=/mnt/ebs1,/mnt/ebs2
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs1.options.path=/mnt/benchmark-ebs/disk1
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs1.options.type=Directory
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs1.mount.path=/mnt/ebs1
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs1.mount.readOnly=false
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs2.options.path=/mnt/benchmark-ebs/disk2
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs2.options.type=Directory
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs2.mount.path=/mnt/ebs2
spark.conf.spark.kubernetes.driver.volumes.hostPath.spark-local-dir-ebs2.mount.readOnly=false
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs1.options.path=/mnt/benchmark-ebs/disk1
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs1.options.type=Directory
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs1.mount.path=/mnt/ebs1
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs1.mount.readOnly=false
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs2.options.path=/mnt/benchmark-ebs/disk2
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs2.options.type=Directory
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs2.mount.path=/mnt/ebs2
spark.conf.spark.kubernetes.executor.volumes.hostPath.spark-local-dir-ebs2.mount.readOnly=false
```

Check effective `SPARK_LOCAL_DIRS`, host mounts and block-manager paths in both
Spark driver/executors. These settings redirect shuffle/spill; they do not imply
that container image/runtime I/O stopped using instance-store NVMe.
