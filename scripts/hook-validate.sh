#!/usr/bin/env bash
# PostToolUse hook: re-run static validation when platform definition files change.
# Exit 2 feeds stderr back to the agent so it fixes the problem immediately.
set -uo pipefail
input=$(cat)
path=$(printf '%s' "$input" | "$(dirname "$0")/py" -c 'import sys,json;print(json.load(sys.stdin).get("tool_input",{}).get("file_path",""))' 2>/dev/null || true)
case "$path" in
  */components/*|*/backends/*|*/profiles/*|*/schemas/*|*/charts/*)
    cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0
    if ! out=$(scripts/py scripts/validate.py 2>&1); then
      echo "$out" >&2
      exit 2
    fi ;;
esac
exit 0
