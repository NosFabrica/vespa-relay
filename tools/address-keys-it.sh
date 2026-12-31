#!/usr/bin/env bash
# `vespa-address-keys` end to end: boots Vespa and the relay on an empty volume kept on event ids, runs AddressKeysIT,
# which kills the relay while the store is moved, and removes it all. About 12 minutes.
# Run it from the repository root, with no other stack of this compose file up.
#
#   tools/address-keys-it.sh              # builds the image first
#   NO_BUILD=1 tools/address-keys-it.sh   # against the vespa-relay image already here
#
# GRADLE overrides the Gradle command.
set -euo pipefail
export COMPOSE_PROJECT_NAME=vespa-relay-address-keys
SCRATCH=$(mktemp -d)
export PARSE_AUDIT_LOCAL_DIR="$SCRATCH/state"
export VESPA_MEM_LIMIT=${VESPA_MEM_LIMIT:-6g} RELAY_MEM_LIMIT=${RELAY_MEM_LIMIT:-2g}
export RELAY_PORT=${RELAY_PORT:-7777}
export RELAY_URL="ws://localhost:$RELAY_PORT"
# An empty store starts on address keys, with nothing to move.
export VESPA_ADDRESS_KEYED=0
# An operator's .env is not what is under test.
COMPOSE=(docker compose --env-file /dev/null -f docker-compose.yml)

finish() {
  code=$?
  [ "$code" = 0 ] || "${COMPOSE[@]}" logs --tail 200 relay || true
  "${COMPOSE[@]}" logs relay | grep 'address keys:' || true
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

${GRADLE:-./gradlew} :relay:probe --tests '*AddressKeysIT*' -PtestHeap=2g -i \
  -DitAddressKeys="$RELAY_URL,$("${COMPOSE[@]}" ps -q relay)"

# A skipped run is green too.
RESULT=$(ls relay/build/test-results/probe/TEST-*AddressKeysIT.xml)
grep -q '<testsuite .*skipped="0"' "$RESULT" || {
  echo "address-keys-it: AddressKeysIT was skipped" >&2
  exit 1
}
echo "address-keys-it: passed"
