#!/usr/bin/env bash
# Restripe demonstration: read the SAME byte range before and after changing
# the stripe width, and show the bytes are identical while the stripe layout
# (headers) changes.  Works against `docker compose up` defaults
# (localhost:8000 / :8081) or a locally started pair via API_URL/SOURCE_URL.
#
#   bash scripts/restripe_demo.sh                # demo, then restore 65536
#   KEEP_LAYOUT=1 bash scripts/restripe_demo.sh  # leave the new width in place
#
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
API_URL="${API_URL:-http://127.0.0.1:8000}"
SOURCE_URL="${SOURCE_URL:-http://127.0.0.1:8081}"
OID="${OBJECT_ID:-demo-archive-001}"
OFFSET="${OFFSET:-65480}"
LENGTH="${LENGTH:-160}"
NEW_WIDTH="${NEW_WIDTH:-16384}"
ORIGINAL="${ORIGINAL:-$ROOT/data/objects/$OID/object.bin}"

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

c_green() { printf '\033[1;32m%s\033[0m\n' "$*"; }
c_blue()  { printf '\033[1;36m%s\033[0m\n' "$*"; }
step()    { printf '\n%s\n' "----------------------------------------------------------------"; c_blue "STEP $*"; }

read_range() {  # $1=output file $2=header dump -> echoes the curl example
  echo "  curl -sS -D $TMP/$2 -o $TMP/$1 \\"
  echo "    '$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH'"
  curl -sS --max-time 30 -D "$TMP/$2" -o "$TMP/$1" \
    "$API_URL/api/v1/objects/$OID/range?offset=$OFFSET&length=$LENGTH"
  grep -iE '^(HTTP/|content-length|x-stripe-data-bytes|x-layout-generation|x-stripes-accessed|x-recovered-stripes)' "$TMP/$2" | sed 's/^/  /'
}

cmp_with_original() {  # $1=file
  OFFSET="$OFFSET" LENGTH="$LENGTH" ORIGINAL="$ORIGINAL" SEG="$TMP/$1" python3 - <<'PY'
import os, sys
from pathlib import Path
orig = Path(os.environ["ORIGINAL"]).read_bytes()
seg = Path(os.environ["SEG"]).read_bytes()
off, ln = int(os.environ["OFFSET"]), int(os.environ["LENGTH"])
ok = seg == orig[off:off+ln]
print(f"  compare response ({len(seg)} bytes) vs object[{off}:{off+ln}]: "
      f"{'IDENTICAL' if ok else 'MISMATCH'}")
sys.exit(0 if ok else 1)
PY
}

step "0. health checks"
curl -fsS --max-time 10 "$SOURCE_URL/health" >/dev/null && echo "  shard-source OK"
curl -fsS --max-time 10 "$API_URL/healthz" >/dev/null && echo "  api OK"
OLD_WIDTH="$(curl -fsS "$API_URL/api/v1/objects/$OID/meta" | python3 -c 'import json,sys; print(json.load(sys.stdin)["stripe_data_bytes"])')"
echo "  current stripe_data_bytes: $OLD_WIDTH"

step "1. BEFORE: read range [$OFFSET, $((OFFSET+LENGTH))) at width $OLD_WIDTH"
read_range before.bin before.h
cmp_with_original before.bin

step "2. switch stripe width to $NEW_WIDTH bytes"
echo "  curl -sS -X POST '$API_URL/api/v1/objects/$OID/restripe' \\"
echo "    -H 'Content-Type: application/json' -d '{\"stripe_data_bytes\": $NEW_WIDTH}'"
curl -fsS --max-time 120 -X POST "$API_URL/api/v1/objects/$OID/restripe" \
  -H 'Content-Type: application/json' \
  -d "{\"stripe_data_bytes\": $NEW_WIDTH}" | python3 -m json.tool | sed 's/^/  /'

step "3. metadata now reports the new width"
echo "  curl -sS '$API_URL/api/v1/objects/$OID/meta' | python3 -m json.tool | head -12"
curl -fsS "$API_URL/api/v1/objects/$OID/meta" | python3 -m json.tool | head -12 | sed 's/^/  /'

step "4. AFTER: the SAME range [$OFFSET, $((OFFSET+LENGTH))) at width $NEW_WIDTH"
read_range after.bin after.h
cmp_with_original after.bin
c_green "Same range, same bytes -- served from the new $NEW_WIDTH-byte layout."

step "5. persistence: manifest.json on disk already points at the new layout"
python3 - "$ROOT/data/objects/$OID/manifest.json" <<'PY' | sed 's/^/  /'
import json, sys
m = json.load(open(sys.argv[1]))
print(f"  on-disk manifest: stripe_data_bytes={m['stripe_data_bytes']} "
      f"layout_dir={m.get('layout_dir', '(legacy stripes/)')} "
      f"generation={m.get('layout_generation', 1)}")
print("  -> after `docker compose restart api` (or down/up) /meta and reads")
print("     keep this width; try: docker compose restart api && \\")
print("     curl -s http://localhost:8000/api/v1/objects/demo-archive-001/meta | head")
PY

if [[ "${KEEP_LAYOUT:-0}" == "1" ]]; then
  c_green "KEEP_LAYOUT=1: leaving width at $NEW_WIDTH (restore later with:"
  echo "  curl -X POST $API_URL/api/v1/objects/$OID/restripe -d '{\"stripe_data_bytes\": $OLD_WIDTH}' -H 'Content-Type: application/json')"
else
  step "6. restore the original width $OLD_WIDTH"
  curl -fsS --max-time 120 -X POST "$API_URL/api/v1/objects/$OID/restripe" \
    -H 'Content-Type: application/json' \
    -d "{\"stripe_data_bytes\": $OLD_WIDTH}" >/dev/null
  read_range restored.bin restored.h
  cmp_with_original restored.bin
  c_green "Layout restored to $OLD_WIDTH bytes/stripe; demo complete."
fi
