# Terraform

Only the cloud *backends* live here — cluster, object storage, Postgres, identity, secret store.
Everything above that is deployed by Helmfile. Pick ONE module per environment:

```
terraform/modules/azure   # AKS, ADLS Gen2, PostgreSQL Flexible Server, Key Vault, workload identity
terraform/modules/aws     # EKS, S3, RDS PostgreSQL, Secrets Manager, IRSA
terraform/examples/<cloud> # minimal root module calling the module
```
Module `outputs` are named to match `profiles/<cloud>/profile.yaml` keys, so filling a profile is mechanical (see `docs/backends.md`).
Conventions: no hardcoded region/names (variables only); tag everything `project`, `environment`, `managed-by=terraform`.
