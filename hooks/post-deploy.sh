#!/usr/bin/env bash
# Run after a successful deploy. Tells the channel what was deployed and, if
# TASK is set, marks that task done so dependants wake up.
#
#   TASK=T1 TO=app,web OPENAPI=docs/api.yaml hooks/post-deploy.sh "API /orders deployed to staging"
#
# Local machine (agentd running): uses the local socket, no credentials needed.
# CI (no agentd): export RELAY_URL and RELAY_MACHINE_TOKEN (a machine token,
# kept in the CI secret store, never in the repo).
set -euo pipefail

MSG="${1:-deploy finished}"
TO="${TO:-*}"
ARGS=(post --to "$TO" --body "$MSG" --commit "${COMMIT:-auto}")
[ -n "${OPENAPI:-}" ] && ARGS+=(--openapi "$OPENAPI")
if [ -n "${TASK:-}" ]; then ARGS+=(--task "$TASK" --done); fi
if [ -n "${RELAY_MACHINE_TOKEN:-}" ]; then ARGS+=(--relay "${RELAY_URL:?RELAY_URL is required in CI}"); fi

exec "${RELAYCTL:-relayctl}" "${ARGS[@]}"
