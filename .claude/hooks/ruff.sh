#!/usr/bin/env bash
set -uo pipefail

file=$(python3 -c 'import json, sys; print(json.load(sys.stdin).get("tool_input", {}).get("file_path", ""))')

[[ "$file" == *.py && -f "$file" ]] || exit 0

cd "${CLAUDE_PROJECT_DIR:-.}" || exit 0

if command -v uv >/dev/null 2>&1; then
  ruff=(uv run --quiet ruff)
else
  ruff=(ruff)
fi

"${ruff[@]}" format --quiet "$file" >/dev/null 2>&1

if ! output=$("${ruff[@]}" check --fix --quiet "$file" 2>&1); then
  printf 'ruff check failed for %s - fix these before continuing:\n%s\n' "$file" "$output" >&2
  exit 2
fi

exit 0
