#!/usr/bin/env bash
# `vespa-compaction` end to end: boots Vespa and the relay on an empty volume, runs CompactionIT, which compacts
# while clients write and read, and removes it all. About 10 minutes.
# Run it from the repository root, with no other stack of this compose file up.
#
#   tools/compaction-it.sh              # builds the image first
#   NO_BUILD=1 tools/compaction-it.sh   # against the vespa-relay image already here
#   SCALE=4 tools/compaction-it.sh      # four times the corpus
#   NODES=2 tools/compaction-it.sh      # two content nodes, one of them killed and crashed on the way
#   NODES=2 COPIES=2 SEARCHABLE=1 ...   # each document on both, indexed on one
#
# GRADLE overrides the Gradle command.
set -euo pipefail
export COMPOSE_PROJECT_NAME=vespa-relay-compaction
SCRATCH=$(mktemp -d)
export PARSE_AUDIT_LOCAL_DIR="$SCRATCH/state"
export VESPA_MEM_LIMIT=${VESPA_MEM_LIMIT:-6g} RELAY_MEM_LIMIT=${RELAY_MEM_LIMIT:-2g}
export RELAY_PORT=${RELAY_PORT:-7777}
export RELAY_URL="ws://localhost:$RELAY_PORT"
# An operator's .env is not what is under test.
COMPOSE=(docker compose --env-file /dev/null -f docker-compose.yml)
NODES=${NODES:-1} COPIES=${COPIES:-1}
case "$NODES" in
  1) ;;
  2)
    COMPOSE+=(-f tools/compaction-two-nodes.yml)
    VESPA_IMAGE=$(sed -n 's/^ *image: \(vespaengine[^ ]*\).*/\1/p' docker-compose.yml)
    export VESPA_IMAGE
    ;;
  *) echo "compaction-it: NODES is 1 or 2" >&2; exit 2 ;;
esac

finish() {
  code=$?
  [ "$code" = 0 ] || "${COMPOSE[@]}" logs --tail 200 relay || true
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
VESPAS=$("${COMPOSE[@]}" ps -q vespa)
if [ "$NODES" != 1 ]; then
  "${COMPOSE[@]}" up -d --no-build --wait vespa-1
  docker exec -i vespa sh -s "$COPIES" "${SEARCHABLE:-$COPIES}" < tools/compaction-two-nodes.sh | tail -3
  # Joined before the relay looks, or it holds writes for a node that has just come.
  joined() { docker exec vespa curl -s 'http://localhost:8080/search/?yql=select+*+from+event+where+true&hits=0' | grep -q '"coverage":100.*"nodes":2'; }
  for _ in $(seq 60); do joined && break; sleep 2; done
  joined
  # From here on the package is the operator's, and the relay must leave it alone.
  AUTO_DEPLOY=false "${COMPOSE[@]}" up -d --no-build --wait --wait-timeout 300 relay
  VESPAS=vespa,vespa-1
fi

${GRADLE:-./gradlew} :relay:probe --tests '*CompactionIT*' -PtestHeap=2g -i \
  -DitCompaction="$RELAY_URL,$("${COMPOSE[@]}" ps -q relay),$VESPAS" \
  -DitCompactionScale="${SCALE:-1}"

# A skipped run is green too.
RESULT=$(ls relay/build/test-results/probe/TEST-*CompactionIT.xml)
grep -q '<testsuite .*skipped="0"' "$RESULT" || {
  echo "compaction-it: CompactionIT was skipped" >&2
  exit 1
}
if "${COMPOSE[@]}" logs relay | grep -E 'OutOfMemoryError'; then
  echo "compaction-it: the relay ran out of memory" >&2
  exit 1
fi
echo "compaction-it: passed"
