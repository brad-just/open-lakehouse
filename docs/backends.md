# Backends & profiles

| Profile | storage | postgres | secrets | cluster |
|---|---|---|---|---|
| `local` | SeaweedFS | CloudNativePG | generated | kind (`make cluster-up`) |
| `ci` | SeaweedFS | CloudNativePG | generated | kind, trimmed components |
| `azure` | ADLS Gen2 | PostgreSQL Flexible Server | Key Vault | AKS |
| `aws` | S3 | RDS PostgreSQL | Secrets Manager | EKS |

Backends mix freely (e.g. `s3` + `in-cluster`): edit `profile.yaml`.

## Cloud workflow
1. `terraform/examples/<cloud>` → fill `CHANGE_ME`, `terraform init && terraform apply` (human-approved).
2. Copy module outputs into `profiles/<cloud>/profile.yaml` (names match 1:1). Keep real values out of git — use a private overlay or a local, uncommitted copy of the profile.
3. **AWS only**: create databases once (`databases_to_create` output) — e.g. a one-off `psql` Job in-cluster. **Azure**: created by Terraform.
4. Point kubectl at the cluster, then `make diff PROFILE=<cloud>` and `make up PROFILE=<cloud>`.
