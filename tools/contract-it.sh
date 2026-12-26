#!/usr/bin/env bash
# The image and docker-compose.yml, end to end: boots Vespa and the relay on an empty volume and a
# state directory that does not exist yet, runs RelayContractIT against it, and removes it all.
# Run it from the repository root, with no other stack of this compose file up.
#
#   tools/contract-it.sh              # builds the image first
#   NO_BUILD=1 tools/contract-it.sh   # against the vespa-relay image already here
#
# GRADLE overrides the Gradle command.
set -euo pipefail
export COMPOSE_PROJECT_NAME=vespa-relay-contract
SCRATCH=$(mktemp -d)
export PARSE_AUDIT_LOCAL_DIR="$SCRATCH/state"
export VESPA_MEM_LIMIT=${VESPA_MEM_LIMIT:-6g} RELAY_MEM_LIMIT=${RELAY_MEM_LIMIT:-2g}
# What RelayContractIT's KDoc asks of its relay; the admin is the key whose secret is 1.
export DEFAULT_LIMIT=25 MAX_LIMIT=40
export RELAY_ADMIN_PUBKEYS=npub10xlxvlhemja6c4dqv22uapctqupfhlxm9h8z3k2e72q4k9hcz7vqpkge6d
export RELAY_STATE_FILE=/var/lib/vespa-relay/relay-state.json
export RELAY_PORT=${RELAY_PORT:-7777}
export RELAY_URL="ws://localhost:$RELAY_PORT"
# An operator's .env is not what is under test.
COMPOSE=(docker compose --env-file /dev/null -f docker-compose.yml)

finish() {
  code=$?
  [ "$code" = 0 ] || "${COMPOSE[@]}" logs --tail 200 state-init relay || true
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
  # The state is uid 10001's; root in a container removes it without sudo.
  docker run --rm --user root --entrypoint rm -v "$SCRATCH:/scratch" vespa-relay -rf /scratch/state || true
  rmdir "$SCRATCH" || true
  exit "$code"
}
trap finish EXIT

BUILD=(--build)
[ -z "${NO_BUILD:-}" ] || BUILD=(--no-build)
"${COMPOSE[@]}" up -d "${BUILD[@]}" --wait --wait-timeout 900 relay

${GRADLE:-./gradlew} :relay:test --tests '*RelayContractIT*' -DitRelay="$RELAY_URL" --rerun -i

# A skipped run is green too.
RESULT=$(ls relay/build/test-results/test/TEST-*RelayContractIT.xml)
grep -q '<testsuite .*skipped="0"' "$RESULT" || {
  echo "contract-it: RelayContractIT was skipped" >&2
  exit 1
}

# The contract bans an author, which has to outlive the container.
"${COMPOSE[@]}" exec -T relay test -s "$RELAY_STATE_FILE" || {
  echo "contract-it: the relay saved no $RELAY_STATE_FILE" >&2
  exit 1
}
if "${COMPOSE[@]}" logs relay | grep -E 'cannot be written|could not be (saved|written)'; then
  echo "contract-it: the relay could not write its state" >&2
  exit 1
fi
echo "contract-it: passed"
