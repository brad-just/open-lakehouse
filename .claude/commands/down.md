---
description: Tear down releases (destructive — asks first)
argument-hint: "[profile=local] [component]"
---
Show what `make down PROFILE=${1:-local}` would remove (`helmfile -e ${1:-local} status`), explain what data is lost, and ask the user to confirm before running it. Never delete namespaces or PVCs unless asked.
