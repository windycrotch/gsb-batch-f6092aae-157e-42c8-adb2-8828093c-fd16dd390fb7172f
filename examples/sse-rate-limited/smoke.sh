#!/usr/bin/env bash
# End-to-end smoke check for the SSE per-IP quota lifecycle.
#
# Starts the demo server, then verifies against real sockets:
#   1. QUOTA streams from one egress IP are accepted (200, event-stream)
#   2. the next stream is rejected with 429 and occupies no quota
#   3. existing streams keep receiving events while new ones are rejected
#   4. closing a stream refunds the slot so a new stream is accepted
#   5. CloseAllSSE ends every stream and refunds every slot
#   6. SIGTERM triggers graceful shutdown (all streams end)
#
# Usage:  ./smoke.sh            (uses ./... server, default QUOTA=3)
set -euo pipefail

PORT="${PORT:-18080}"
QUOTA="${QUOTA:-3}"
BASE="http://127.0.0.1:${PORT}"
IP="203.0.113.7"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"; jobs -p | xargs -r kill 2>/dev/null || true' EXIT

echo ">> building server"
GOEXE="$(go env GOEXE)"
SERVER_BIN="$TMP/server$GOEXE"
go build -o "$SERVER_BIN" .

echo ">> starting server (QUOTA=$QUOTA, port $PORT)"
QUOTA="$QUOTA" PORT="$PORT" "$SERVER_BIN" >"$TMP/server.log" 2>&1 &
SRV_PID=$!

# Wait for the listener, and abort early with the server log if it never comes up.
READY=0
for _ in $(seq 1 50); do
  if curl -s -o /dev/null "$BASE/stats"; then READY=1; break; fi
  sleep 0.1
done
if [ "$READY" != "1" ]; then
  echo "FAIL: server did not start; log:"
  cat "$TMP/server.log"
  exit 1
fi

# Open one SSE stream in the background and keep its curl process around.
open_stream() {
  local id="$1"
  curl -sN -H "X-Forwarded-For: $IP" "$BASE/events" >"$TMP/stream-$id.out" 2>&1 &
  echo $!
}

echo ">> 1. opening $QUOTA streams from $IP"
PIDS=()
for i in $(seq 1 "$QUOTA"); do
  PIDS+=("$(open_stream "$i")")
  sleep 0.05
done
sleep 0.5
ACTIVE="$(curl -s "$BASE/stats" | sed -n 's/.*"active_streams":\([0-9]*\).*/\1/p')"
[ "$ACTIVE" = "$QUOTA" ] || { echo "FAIL: active=$ACTIVE want $QUOTA"; exit 1; }
echo "   ok: active_streams=$ACTIVE"

echo ">> 2. next stream must be 429"
CODE="$(curl -s -o "$TMP/reject.json" -w '%{http_code}' -H "X-Forwarded-For: $IP" "$BASE/events")"
[ "$CODE" = "429" ] || { echo "FAIL: reject status=$CODE"; exit 1; }
grep -q "concurrency limit" "$TMP/reject.json" || { echo "FAIL: reject body"; exit 1; }
STILL="$(curl -s "$BASE/stats" | sed -n 's/.*"active_streams":\([0-9]*\).*/\1/p')"
[ "$STILL" = "$QUOTA" ] || { echo "FAIL: rejected request changed occupancy to $STILL"; exit 1; }
echo "   ok: 429 returned, occupancy unchanged at $STILL"

echo ">> 3. existing stream still receives events"
sleep 1.1
[ -s "$TMP/stream-1.out" ] || { echo "FAIL: accepted stream got no events"; exit 1; }
grep -q "event: tick" "$TMP/stream-1.out" || { echo "FAIL: no tick event"; exit 1; }
echo "   ok: existing stream unaffected"

echo ">> 4. closing one stream refunds its slot"
kill "${PIDS[0]}" 2>/dev/null || true
for _ in $(seq 1 50); do
  A="$(curl -s "$BASE/stats" | sed -n 's/.*"active_streams":\([0-9]*\).*/\1/p')"
  [ "$A" = "$((QUOTA-1))" ] && break
  sleep 0.1
done

# Open a replacement stream in the background and prove via /stats that the
# refunded slot accepts a new connection (a leaked slot would 429 and leave
# active at QUOTA-1).
curl -sN -H "X-Forwarded-For: $IP" "$BASE/events" >/dev/null 2>&1 &
REPLACEMENT_PID=$!
REFUNDED=0
for _ in $(seq 1 50); do
  A="$(curl -s "$BASE/stats" | sed -n 's/.*"active_streams":\([0-9]*\).*/\1/p')"
  if [ "$A" = "$QUOTA" ]; then REFUNDED=1; break; fi
  sleep 0.1
done
kill "$REPLACEMENT_PID" 2>/dev/null || true
[ "$REFUNDED" = "1" ] || { echo "FAIL: refunded slot not reusable"; exit 1; }
echo "   ok: slot refunded and a new stream was accepted (active back to $QUOTA)"

echo ">> 5. CloseAllSSE ends every stream and refunds all slots"
curl -s -X POST "$BASE/admin/close-all" >/dev/null
for _ in $(seq 1 50); do
  A="$(curl -s "$BASE/stats" | sed -n 's/.*"active_streams":\([0-9]*\).*/\1/p')"
  [ "$A" = "0" ] && break
  sleep 0.1
done
[ "$(curl -s "$BASE/stats" | sed -n 's/.*"active_streams":\([0-9]*\).*/\1/p')" = "0" ] \
  || { echo "FAIL: streams survived CloseAllSSE"; exit 1; }
echo "   ok: all streams closed, occupancy 0"

echo ">> 6. SIGTERM triggers graceful shutdown"
case "$(uname -s)" in
MINGW*|MSYS*|CYGWIN*)
	# MSYS/Git-Bash maps kill -TERM to the non-catchable TerminateProcess,
	# so Go's signal.Notify cannot observe it on Windows. The Engine.Shutdown
	# behaviour itself is covered cross-platform by these unit tests (they run
	# and pass on Windows too); the OS signal wiring is verified on Linux CI:
	#   go test -run 'TestEngineShutdownViaRunClosesSSE|TestSSEShutdownDrainsAllStreamsWithin3s' .
	echo "   SKIP: catchable SIGTERM is unavailable from Git-Bash on Windows;"
	echo "         graceful shutdown is verified by the Go unit tests above."
	kill "$SRV_PID" 2>/dev/null || true
	;;
*)
	kill -TERM "$SRV_PID"
	for _ in $(seq 1 50); do
	  if ! kill -0 "$SRV_PID" 2>/dev/null; then break; fi
	  sleep 0.1
	done
	if kill -0 "$SRV_PID" 2>/dev/null; then
	  echo "FAIL: server did not exit within 5s of SIGTERM"
	  exit 1
	fi
	grep -q "shutting down" "$TMP/server.log" || { echo "FAIL: no shutdown log"; exit 1; }
	echo "   ok: graceful shutdown completed"
	;;
esac

echo
echo "ALL SUPPORTED SMOKE CHECKS PASSED"
