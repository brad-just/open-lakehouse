# Postgres backends

Every backend satisfies one contract (see `docs/contracts.md`): a Secret `<component>-db` in the
component's namespace with keys `host port database username password jdbc-url uri`.
The `platform` chart (charts/lakehouse-core) produces it, so component values rarely need backend-specific
files. Add `backends/postgres/<backend>/<component>.yaml.gotmpl` only when a backend needs component-specific tweaks.

| Backend | Provided by | Notes |
|---|---|---|
| `in-cluster` | CloudNativePG | Default for `local`. Generated passwords. |
| `azure-flexible` | Terraform `modules/azure` + Key Vault + ESO | |
| `aws-rds` | Terraform `modules/aws` + Secrets Manager + ESO | |
