# Credentials and private data

Use short-lived AWS CLI/SSO or role credentials, workload IRSA, and external vendor
values. Do not place credential values in engine properties, Dockerfiles, command
arguments, checked-in environment files, screenshots or public benchmark logs.

## Local-only files

- `config/local/`: account IDs, registries, buckets, contexts and private endpoints.
- `infrastructure/eks/local/`: environment/test tfvars; local backend override/state.
- `gradle/local.gradle`: optional private Maven repositories and authentication.
- Root `calibration/`: private customer-derived profiles; public profiles remain in
  `config/calibration/` and the documented public resources.
- `build/`: plans, logs, generated manifests, metrics, images and test outputs.
- Onehouse values: **outside the repository**, e.g. `~/onehouse-values.yaml`.

Terraform state and saved plans can contain sensitive data. Keep them on protected
storage or an approved locked remote backend, never in Git. Helm stores values and
Secrets in the cluster; restrict access to its namespaces and backups. Do not export
`helm get values` or secret YAML into this project. AWS account IDs and resource names
are not credentials, but live site identifiers still belong in local configuration.

## Required checks

```bash
python3 scripts/checks/install-gitleaks.py
scripts/install-hooks
python3 scripts/checks/scan-secrets.py
python3 scripts/checks/scan-secrets.py --staged
# Optional additional audit of existing commit history:
python3 scripts/checks/scan-secrets.py --history
```

The installer pins [Gitleaks](https://github.com/gitleaks/gitleaks) 8.30.1 and verifies
the release archive against the publisher's SHA-256 checksums. An installed compatible
binary can be supplied through `GITLEAKS_BIN` instead. No tool binary is committed.

The default scan checks tracked files and nonignored new files. The commit hook checks
exact staged contents, including force-added files; it blocks private/generated paths.
Scans include compressed metric archives. Findings show only filename, line and rule,
never credential values. The configuration extends Gitleaks' default rules rather
than excluding all tests, examples or documentation. Synthetic test markers used to
verify detection are created only in temporary repositories.

The hook is local to each checkout; Git does not install it on clone. Run
`scripts/install-hooks` in each checkout. A conflicting existing hooksPath is not
silently overwritten. CI runs the same checks; bypassing the local hook does not make
a file safe to share. Automated scans reduce risk, but no detector guarantees that
arbitrary private text contains no secret. Review the staged diff as well.

If a credential is found, unstage/remove it, rotate it with its issuer if exposed,
and rerun the staged check. Deleting it from the working tree does not erase Git
history. Do not publish the raw finding or rewrite shared history without coordination.
