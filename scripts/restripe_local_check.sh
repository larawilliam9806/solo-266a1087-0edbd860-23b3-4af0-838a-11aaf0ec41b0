#!/usr/bin/env bash
# One-command restripe verification WITHOUT Docker: seed, unit tests, start
# both uvicorn apps, run the restripe self-test (concurrent reads during the
# switch + failure modes), RESTART both services to prove the new layout
# persists, kill the API mid-restripe to prove the old layout survives an
# interrupted switch, then restore the data directory to its pristine state.
#
#   bash scripts/restripe_local_check.sh
#
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON="${PYTHON:-python3}"
API_PORT="${API_PORT:-8000}"
SOURCE_PORT="${SOURCE_PORT:-8081}"
API_URL="http://127.0.0.1:${API_PORT}"
SOURCE_URL="http://127.0.0.1:${SOURCE_PORT}"
OID="${OBJECT_ID:-demo-archive-001}"
LOG_DIR="$(mktemp -d /tmp/arc-restripe-check.XXXXXX)"
PAUSE="${RESTRIPE_PAUSE_AFTER_STAGE_SECONDS:-0}"

SRC_PID=""
API_PID=""
_force_wait() {  # bounded wait: TERM, brief grace, then KILL
  for _ in $(seq 1 15); do
    { [[ -z "$API_PID" ]] || ! kill -0 "$API_PID" 2>/dev/null; } && \
    { [[ -z "$SRC_PID" ]] || ! kill -0 "$SRC_PID" 2>/dev/null; } && return 0
    sleep 0.2
  done
  [[ -n "$API_PID" ]] && kill -9 "$API_PID" 2>/dev/null || true
  [[ -n "$SRC_PID" ]] && kill -9 "$SRC_PID" 2>/dev/null || true
  wait 2>/dev/null || true
}
cleanup() {
  [[ -n "$API_PID" ]] && kill "$API_PID" 2>/dev/null || true
  [[ -n "$SRC_PID" ]] && kill "$SRC_PID" 2>/dev/null || true
  _force_wait
  echo "[restripe-check] logs kept in $LOG_DIR"
}
trap cleanup EXIT

start_source() {
  DATA_DIR="$ROOT/data" OBJECT_ID="$OID" PYTHONPATH="$ROOT/shard_source" \
    nohup "$PYTHON" -m uvicorn server:app --host 127.0.0.1 --port "$SOURCE_PORT" \
    >"$LOG_DIR/source.$1.log" 2>&1 &
  SRC_PID=$!
  curl -fsS --retry 60 --retry-connrefused --retry-delay 1 "$SOURCE_URL/health" -o /dev/null \
    || { echo "shard-source failed to start; see $LOG_DIR/source.$1.log"; exit 1; }
}

start_api() {
  MANIFEST_URL="$SOURCE_URL/manifest/$OID" \
  SHARD_SOURCE_BASE_URL="$SOURCE_URL" \
  SHARD_TIMEOUT_SECONDS="${SHARD_TIMEOUT_SECONDS:-2}" MANIFEST_RETRIES=30 \
  DATA_DIR="$ROOT/data" \
  RESTRIPE_PAUSE_AFTER_STAGE_SECONDS="$PAUSE" \
  PYTHONPATH="$ROOT/api" \
    nohup "$PYTHON" -m uvicorn app.main:app --host 127.0.0.1 --port "$API_PORT" \
    >"$LOG_DIR/api.$1.log" 2>&1 &
  API_PID=$!
  curl -fsS --retry 60 --retry-connrefused --retry-delay 1 "$API_URL/healthz" -o /dev/null \
    || { echo "api failed to start; see $LOG_DIR/api.$1.log"; exit 1; }
}

start_services() {
  start_source "$1"
  start_api "$1"
}

stop_services() {
  [[ -n "$API_PID" ]] && kill "$API_PID" 2>/dev/null || true
  [[ -n "$SRC_PID" ]] && kill "$SRC_PID" 2>/dev/null || true
  _force_wait
  API_PID=""; SRC_PID=""
  sleep 0.5
}

meta_width() {
  curl -fsS "$API_URL/api/v1/objects/$OID/meta" | "$PYTHON" -c 'import json,sys; print(json.load(sys.stdin)["stripe_data_bytes"])'
}

check() { # $1=name $2=ok(0/1)
  if [[ "$2" == "0" ]]; then echo "  PASS  $1"; else echo "  FAIL  $1"; FAILED=1; fi
}
FAILED=0

echo "[restripe-check] root=$ROOT logs=$LOG_DIR"

echo "[restripe-check] 1/8 seed + unit tests"
"$PYTHON" "$ROOT/shard_source/seed.py" --data-dir "$ROOT/data" --object-id "$OID"
PYTHONPATH="$ROOT/api" "$PYTHON" -m unittest discover -s "$ROOT/tests" || exit 1

echo "[restripe-check] 2/8 start services (round 1)"
start_services round1

echo "[restripe-check] 3/8 restripe self-test (concurrency + failure modes)"
"$PYTHON" "$ROOT/scripts/restripe_selftest.py" \
  --api "$API_URL" --source "$SOURCE_URL" --object-id "$OID" \
  --original "$ROOT/data/objects/$OID/object.bin" --data-dir "$ROOT/data" \
  || { echo "[restripe-check] self-test FAILED"; tail -30 "$LOG_DIR/api.round1.log"; exit 1; }

echo "[restripe-check] 4/8 RESTART both services (persistence check)"
WIDTH_BEFORE="$(meta_width)"
echo "[restripe-check] width before restart: $WIDTH_BEFORE"
stop_services
start_services round2

echo "[restripe-check] 5/8 verify layout survived the restart, then restore 65536"
"$PYTHON" "$ROOT/scripts/restripe_selftest.py" --mode verify --expect-width "$WIDTH_BEFORE" \
  --api "$API_URL" --source "$SOURCE_URL" --object-id "$OID" \
  --original "$ROOT/data/objects/$OID/object.bin" || { echo "verify FAILED"; exit 1; }
"$PYTHON" "$ROOT/scripts/restripe_selftest.py" --mode restore --restore-width 65536 \
  --api "$API_URL" --source "$SOURCE_URL" --object-id "$OID" \
  --original "$ROOT/data/objects/$OID/object.bin" || { echo "restore FAILED"; exit 1; }

echo "[restripe-check] 6/8 kill -9 the API mid-restripe (shutdown before the switch)"
stop_services
PAUSE=6 start_services round3   # restripe pauses 6s between staging and commit
curl -fsS --max-time 30 -X POST "$API_URL/api/v1/objects/$OID/restripe" \
  -H 'Content-Type: application/json' -d '{"stripe_data_bytes": 16384}' \
  >"$LOG_DIR/killed-restripe-response.json" 2>&1 &
CURL_PID=$!
sleep 2.5                     # staging done, commit paused -> kill inside the window
kill -9 "$API_PID" 2>/dev/null || true
wait "$API_PID" 2>/dev/null || true
API_PID=""
wait "$CURL_PID" 2>/dev/null || true   # the restripe request dies with the process
DISK_WIDTH="$("$PYTHON" -c 'import json; print(json.load(open("'"$ROOT"'/data/objects/'"$OID"'/manifest.json"))["stripe_data_bytes"])')"
[[ "$DISK_WIDTH" == "65536" ]]; check "on-disk manifest still 65536 after kill -9" $?
[[ -d "$ROOT/data/objects/$OID/layouts" || -d "$ROOT/data/objects/$OID/.restripe-staging" ]]
check "interrupted restripe left staged artifacts behind" $?

echo "[restripe-check] 7/8 restart: old layout serves, staged garbage collected"
PAUSE=0 start_api round4   # only the API died; the source kept running
[[ "$(meta_width)" == "65536" ]]; check "meta still reports 65536 after restart" $?
curl -fsS --max-time 10 -o "$LOG_DIR/post-kill-read.bin" \
  "$API_URL/api/v1/objects/$OID/range?offset=65480&length=160"
cmp -s "$LOG_DIR/post-kill-read.bin" \
  <(dd if="$ROOT/data/objects/$OID/object.bin" bs=1 skip=65480 count=160 2>/dev/null)
check "range read byte-identical on the old layout" $?
# the interrupted restripe's staged layout + staging dir must be collected,
# while the ACTIVE layout directory (layouts/<gen> per meta) is kept
"$PYTHON" - "$ROOT/data/objects/$OID" <<'PY'
import json, sys
from pathlib import Path
obj = Path(sys.argv[1])
manifest = json.loads((obj / "manifest.json").read_text())
active = manifest.get("layout_dir", "")
leftovers = []
if (obj / ".restripe-staging").exists():
    leftovers.append(".restripe-staging")
layouts = obj / "layouts"
if layouts.is_dir():
    leftovers += [
        f"layouts/{c.name}" for c in layouts.iterdir()
        if f"layouts/{c.name}" != active
    ]
if leftovers:
    print("leftover artifacts:", leftovers)
    sys.exit(1)
print(f"clean: only the active layout ({active or 'stripes/'}) remains")
PY
check "startup collected the interrupted restripe's artifacts" $?
[[ "$FAILED" == "0" ]] || { echo "[restripe-check] kill-window checks FAILED"; exit 1; }

echo "[restripe-check] 8/8 stop services and restore pristine demo data"
stop_services
"$PYTHON" "$ROOT/shard_source/seed.py" --data-dir "$ROOT/data" --object-id "$OID" --force
rm -rf "$ROOT/data/objects/$OID/layouts" "$ROOT/data/objects/$OID/.restripe-staging"

echo "[restripe-check] ALL RESTRIPE CHECKS PASSED (selftest + restart + kill-window + restore)"
