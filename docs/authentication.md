# Authentication

The local profile runs with **no authentication** on purpose. Every place that talks to another service reads its credentials in exactly one spot, and all of them are optional, so adding auth later is configuration, not a rewrite.

| Service | Turn it on | Where clients pick it up |
|---|---|---|
| Airbyte | Airbyte chart auth values in `components/airbyte` (`global.auth`) | Terraform: `TF_VAR_airbyte_client_id` + `TF_VAR_airbyte_client_secret` (or `TF_VAR_airbyte_bearer_token`), wired in `terraform/ingestion/main.tf`. DAGs: `AIRBYTE_CLIENT_ID`/`AIRBYTE_CLIENT_SECRET` or `AIRBYTE_API_TOKEN`, chosen by `lakehouse.airbyte.auth.authenticator_from_settings`; to add a new scheme, subclass `Authenticator` in `src/lakehouse/airbyte/auth.py`. |
| Trino | Password or JWT authenticator in `components/trino` (needs HTTPS) | dbt: `TRINO_METHOD` (`ldap` for user/password, `jwt`), `TRINO_USER`, `TRINO_PASSWORD` / `TRINO_JWT`, read by `dbt/profiles.yml` (set `TRINO_SCHEME=https` too). |
| Airflow | Replace the default `admin/admin` user; configure an auth manager (OIDC/LDAP) in `components/airflow` | `scripts/dag-run.sh` and the smoke suite read `AIRFLOW_USER`/`AIRFLOW_PASSWORD`. |
| Superset | `AUTH_TYPE` in its `configOverrides` (OAuth, LDAP) | none (humans only) |
| Polaris | external IdP / OIDC in `components/polaris` (today: internal OAuth2 with generated principals) | Trino/Spark catalog properties in `backends/storage/*` |
| Git-sync (private repo) | `dags.credentialsSecret` (HTTPS token) or `dags.sshKeySecret` in the profile | Secret created by ESO |

## How credentials reach the DAGs

`components/airflow/values.yaml.gotmpl` loads an **optional** Secret named `lakehouse-pipeline-auth` into every Airflow pod (`extraEnvFrom`) and into the dbt pod launched by the DAGs. Create it by hand for a try-out, or (recommended) have External Secrets Operator materialise it from your secret store:

```bash
kubectl -n airflow create secret generic lakehouse-pipeline-auth \
  --from-literal=AIRBYTE_CLIENT_ID=... --from-literal=AIRBYTE_CLIENT_SECRET=... \
  --from-literal=TRINO_METHOD=ldap --from-literal=TRINO_SCHEME=https --from-literal=TRINO_USER=dbt --from-literal=TRINO_PASSWORD=...
```

Restart the Airflow pods afterwards. With the Secret absent nothing changes: requests are sent without credentials.

## Rules

- Never put credentials in `pipeline.yaml`, `*.tfvars` or the profile. Pipeline secrets go through `source.secrets` → `TF_VAR_source_secrets`.
- Auth for end users (Superset, Trino) and for service-to-service calls are separate: add a service account for the DAGs rather than reusing a person's login.
