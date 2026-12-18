@AGENTS.md

## Claude Code specifics
- Use the project skills (`add-component`, `add-backend`, `deploy`, `run-benchmark`, `troubleshoot`, `upgrade-chart`, `new-profile`) — each wraps a `make` target; the skill supplies judgment, the script supplies determinism.
- A PostToolUse hook runs `make validate` after edits under `components/ backends/ profiles/ schemas/ charts/`. If it fails, fix before continuing.
- Read-only kubectl/helm and `make validate|diff|status|test|doctor` are pre-approved. Applies, deletes and terraform apply/destroy prompt.
