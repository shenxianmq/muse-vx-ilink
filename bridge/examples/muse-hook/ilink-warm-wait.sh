#!/usr/bin/env bash
# Warm wait: after sending a reply, the worker stays alive for a short
# idle window instead of exiting, so a follow-up message from the user
# is handled by the already-warm worker (context loaded) instead of
# paying a full cold start per message.
#
# Output (single line on stdout):
#   NEW_MESSAGES  a committed batch is waiting in the pending queue
#   IDLE_TIMEOUT  nobody spoke for ILINK_WARM_IDLE seconds (or warm disabled)
#   TOTAL_CAP     this warm session hit ILINK_WARM_TOTAL seconds
#
# Env: ILINK_HOOK_STATE_DIR (legacy alias ILINK_HOOK_STATE),
#      ILINK_WARM_IDLE (default 180; 0 disables warm wait),
#      ILINK_WARM_TOTAL (default 1800; 0 disables warm wait),
#      ILINK_WARM_POLL (default 5).
set -uo pipefail
umask 077

STATE_DIR=${ILINK_HOOK_STATE_DIR:-${ILINK_HOOK_STATE:-$HOME/hooks/state}}
WARM=$STATE_DIR/ilink-warm.json
PENDING=$STATE_DIR/ilink-pending.json
COMMIT_PENDING=$STATE_DIR/ilink-commit-pending.json
IDLE=${ILINK_WARM_IDLE:-180}
TOTAL=${ILINK_WARM_TOTAL:-1800}
POLL=${ILINK_WARM_POLL:-5}

is_uint() {
  case "$1" in
    ''|*[!0-9]*) return 1 ;;
    *) return 0 ;;
  esac
}

is_uint "$IDLE" || IDLE=180
is_uint "$TOTAL" || TOTAL=1800
is_uint "$POLL" || POLL=5
[ "$POLL" -lt 1 ] && POLL=5

if [ "$IDLE" -eq 0 ] || [ "$TOTAL" -eq 0 ]; then
  echo IDLE_TIMEOUT
  exit 0
fi

mkdir -p "$STATE_DIR"
WAITER_ID="warm-$(date +%s)-$$-${RANDOM:-0}"
now_s=$(date +%s)

# Only inherit `since` from an existing marker that is STILL ALIVE
# (heartbeat <= 45s old and until > now). A stale marker left behind by a
# crashed earlier session starts a fresh warm window instead of exiting
# immediately with TOTAL_CAP.
since=$now_s
if [ -f "$WARM" ]; then
  prev_since=$(jq -r '.since // empty' "$WARM" 2>/dev/null || true)
  prev_hb=$(jq -r '.heartbeat // 0' "$WARM" 2>/dev/null || echo 0)
  prev_until=$(jq -r '.until // 0' "$WARM" 2>/dev/null || echo 0)
  if is_uint "$prev_since" && is_uint "$prev_hb" && is_uint "$prev_until"; then
    if [ $((now_s - prev_hb)) -le 45 ] && [ "$prev_until" -gt "$now_s" ]; then
      since=$prev_since
    fi
  fi
fi

activity=$now_s
cap=$((since + TOTAL))
deadline=$((activity + IDLE))
[ "$deadline" -gt "$cap" ] && deadline=$cap

write_marker() {
  local tmp="$WARM.tmp.$$"
  if jq -n \
        --argjson s "$since" --argjson a "$activity" \
        --argjson h "$(date +%s)" --argjson u "$cap" \
        --arg id "$WAITER_ID" \
        '{since: $s, activity: $a, heartbeat: $h, until: $u, waiter_id: $id}' \
        > "$tmp" 2>/dev/null && mv "$tmp" "$WARM" 2>/dev/null; then
    return 0
  fi
  rm -f "$tmp" 2>/dev/null || true
  return 1
}

cleanup_own_marker() {
  [ -f "$WARM" ] || return 0
  local cur_id
  cur_id=$(jq -r '.waiter_id // empty' "$WARM" 2>/dev/null || true)
  if [ "$cur_id" = "$WAITER_ID" ]; then
    rm -f "$WARM" 2>/dev/null || true
  fi
}

if ! write_marker; then
  echo "ilink-warm-wait: failed to write warm marker $WARM" >&2
  echo IDLE_TIMEOUT
  exit 1
fi

while :; do
  n=$(date +%s)
  if [ -s "$PENDING" ] && [ ! -f "$COMMIT_PENDING" ]; then
    # Only wake on a committed pending batch (no embedded .commit or legacy commit-pending)
    if jq -e 'type == "object" and (.msgs | type == "array") and ((.msgs | length) > 0) and (.commit == null)' "$PENDING" >/dev/null 2>&1; then
      echo NEW_MESSAGES
      exit 0
    fi
  fi
  if [ "$n" -ge "$deadline" ]; then
    cleanup_own_marker
    if [ "$n" -ge "$cap" ]; then echo TOTAL_CAP; else echo IDLE_TIMEOUT; fi
    exit 0
  fi
  if ! write_marker; then
    echo "ilink-warm-wait: failed to refresh warm marker $WARM" >&2
    cleanup_own_marker
    echo IDLE_TIMEOUT
    exit 1
  fi
  sleep "$POLL"
done
