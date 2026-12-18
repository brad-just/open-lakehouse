---
name: troubleshoot
description: Diagnose a failing or unhealthy deployment (CrashLoopBackOff, pending pods, failed helm release, failed smoke test). Use for "why is X down/failing".
---
# Troubleshoot (read-only first)

Work down this list; stop at the first cause found.
1. `make status`; `kubectl get pods -A | grep -v Running`.
2. Contracts: does `kubectl -n <ns> get secret <component>-db lakehouse-storage` exist? (Missing → `platform` release failed or consumer not in registry `uses`.) In-cluster DB: `kubectl -n lakehouse-system get cluster,database`.
3. External backends: `kubectl get externalsecret -A`, `kubectl get clustersecretstore lakehouse` — look at `.status.conditions` (auth/identity problems show up here).
4. Pod: `kubectl -n <ns> describe pod`, `logs --previous`. Pending → resources/PVC/node selectors; ImagePull → image tag/registry; OOMKilled → raise limits in `profiles/<env>/values/`.
5. Order/dependency: confirm `needs` in the registry match what the component needs at startup (Airbyte/Airflow wait on DB).
Fix by changing git-tracked values and redeploying — avoid `kubectl edit`. Ask before deleting anything.
