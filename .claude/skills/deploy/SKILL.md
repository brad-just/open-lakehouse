---
name: deploy
description: Deploy or update the platform (all components or one) to a profile's cluster. Use for "deploy", "install", "bring up", "apply" requests.
---
# Deploy

1. `make doctor` — stop and report if tools/cluster are missing.
2. `make validate`.
3. Confirm the **target cluster context** with the user (`kubectl config current-context`). Local = `kind-lakehouse`; never assume a cloud context is safe.
4. `make diff PROFILE=<p> [COMPONENT=<c>]` — summarize the changes in plain words.
5. For anything other than `local`, get explicit user approval before `make up`.
6. `make up PROFILE=<p> [COMPONENT=<c>]`, then `make test PROFILE=<p>`.
If an install fails, switch to the `troubleshoot` skill; helm is `atomic` so a failed release rolls back. Do not delete PVCs/namespaces to "fix" things without asking.
