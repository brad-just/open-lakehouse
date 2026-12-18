---
name: new-profile
description: Create a deployment profile (environment) such as staging, a second cloud account or a hybrid (cloud storage + in-cluster Postgres). Use when asked for a new environment.
---
# New profile

1. Copy the closest `profiles/<env>/` → `profiles/<new>/` (profile.yaml + values/).
2. Set `storage.backend`, `postgres.backend`, `secrets.backend` independently — hybrids are valid (e.g. `s3` + `in-cluster`). Use `CHANGE_ME` for anything environment-specific; never commit real IDs.
3. Add `<new>` to `environments:` in `helmfile.yaml.gotmpl` (the only edit outside `profiles/`).
4. Fill sizing in `profiles/<new>/values/*.yaml.gotmpl`.
5. `make validate`; `make diff PROFILE=<new>` (needs a cluster context).
