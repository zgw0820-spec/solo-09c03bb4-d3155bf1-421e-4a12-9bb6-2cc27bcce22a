#!/usr/bin/env bash
# End-to-end self test without Docker.
# Starts the target and loadgen locally, runs one scenario, checks the totals.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="${PYTHON:-python3}"
TARGET_PORT="${TARGET_PORT:-18001}"
LOADGEN_PORT="${LOADGEN_PORT:-18000}"
TMP="$(mktemp -d)"
trap 'kill ${TARGET_PID:-} ${LOADGEN_PID:-} 2>/dev/null || true; rm -rf "$TMP"' EXIT

cd "$ROOT"
"$PY" -m uvicorn mock_service:app --port "$TARGET_PORT" --log-level warning >"$TMP/target.log" 2>&1 &
TARGET_PID=$!
LOADGEN_TARGET_URL="http://127.0.0.1:$TARGET_PORT" \
  "$PY" -m uvicorn app.main:app --port "$LOADGEN_PORT" --log-level warning >"$TMP/loadgen.log" 2>&1 &
LOADGEN_PID=$!

for _ in $(seq 1 100); do
  curl -fsS "http://127.0.0.1:$TARGET_PORT/healthz" >/dev/null 2>&1 && \
  curl -fsS "http://127.0.0.1:$LOADGEN_PORT/healthz" >/dev/null 2>&1 && break
  sleep 0.1
done

echo "== configure target: seq 3 slow (800ms), seq 10/11 fail 503"
curl -fsS -X POST "http://127.0.0.1:$TARGET_PORT/admin/config" \
  -H 'content-type: application/json' \
  -d '{"default_ms": 20, "seq_delays_ms": {"3": 800}, "fail_seqs": [10, 11]}'
echo

echo "== start run: 10 rps, 12 total, 1 in flight, 300ms deadline"
START=$(curl -fsS -X POST "http://127.0.0.1:$LOADGEN_PORT/runs" \
  -H 'content-type: application/json' \
  -d '{"rps": 10, "total": 12, "max_in_flight": 1, "timeout_ms": 300}')
RUN_ID=$(echo "$START" | "$PY" -c 'import json,sys; print(json.load(sys.stdin)["run_id"])')
echo "run_id=$RUN_ID"

for _ in $(seq 1 200); do
  SNAP=$(curl -fsS "http://127.0.0.1:$LOADGEN_PORT/runs/$RUN_ID")
  if echo "$SNAP" | grep -q '"state": *"completed"'; then break; fi
  sleep 0.1
done
echo "== final snapshot"
echo "$SNAP" | "$PY" -m json.tool

SNAP="$SNAP" "$PY" - <<'PY'
import json, os, sys
s = json.loads(os.environ["SNAP"])
assert s["state"] == "completed", s
assert s["accounted"] == 12, s
assert s["on_time"] + s["queue_timeout"] + s["response_timeout"] + s["failed"] == 12, s
assert s["response_timeout"] >= 1, s
assert s["failed"] == 2, s
assert s["in_flight"] == 0, s
print("SELFTEST OK:", {k: s[k] for k in
      ("on_time", "queue_timeout", "response_timeout", "failed", "accounted")})
PY
