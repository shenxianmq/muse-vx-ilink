#!/usr/bin/env bash
# iLink 微信分身：长轮询收消息（hook 版，v1.4.0-shenfu.1）
# 每一轮脚本运行 = 一次 getupdates 长轮询（服务端 hold 最多 35s，有消息立刻返回）。
#
# 核心可靠性契约：
#   1. 单实例锁（ilink-watch.lock）+ 驱动互斥锁（ilink-driver.lock）：
#      Linux 优先原生 flock，macOS/无 flock 环境自动透明降级到 Python fcntl.flock，
#      绝不因缺少 flock 命令而静默退出假死。
#   2. 统一队列锁（ilink.py queue）：
#      pending 与 commit 在同一份 ilink-pending.json 中原子落盘，commit 成功后再清除
#      内嵌 commit 字段开放认领；processing 带 claim_id 租约，活跃期间不重复唤醒第二个
#      worker，超时则前置合并回 pending（绝不裸 mv 覆盖新消息）。
#   3. 告警闭环（alert-state.json）：
#      - token_expired：观察窗过后首报 + 每小时复报
#      - poll_failing：连续失败满 10 分钟首报 + 每小时复报
#      - stuck_alert：队列积压/回收超 10 分钟随 wake 带出（仅实际 wake 时更新计时）
#      - recovered：曾告警的异常恢复后统一清状态并报一次平安
#   4. 私有权限与 dry-run 纯净：
#      umask 077；HATCH_HOOK_DRY_RUN=1 时不触碰心跳、队列、typing 或告警状态。
set -euo pipefail
umask 077

if [ -z "${HATCH_HOOK_RUNTIME:-}" ] || [ ! -r "$HATCH_HOOK_RUNTIME" ]; then
  echo "ilink-watch: HATCH_HOOK_RUNTIME is unset or unreadable" >&2
  exit 1
fi
# shellcheck source=/dev/null
source "$HATCH_HOOK_RUNTIME"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BRIDGE_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

# Paths aligned with ilink.py: ILINK_DATA_DIR defaults to <bridge>/data
BRIDGE=${ILINK_DATA_DIR:-$BRIDGE_DIR/data}
STATE_DIR=${ILINK_HOOK_STATE_DIR:-${ILINK_HOOK_STATE:-$HOME/hooks/state}}
CLIENT=${ILINK_CLIENT:-$BRIDGE_DIR/ilink-client.py}
[ -f "$CLIENT" ] || CLIENT="$BRIDGE_DIR/ilink.py"
DRY=${HATCH_HOOK_DRY_RUN:-0}

# Prefer repo venv python when available so uv/system python mismatches cannot occur
PY_BIN="$BRIDGE_DIR/venv/bin/python"
if [ ! -x "$PY_BIN" ]; then
  PY_BIN=$(command -v python3 || true)
fi
if [ -z "$PY_BIN" ]; then
  echo "ilink-watch: python3 not found in PATH" >&2
  exit 1
fi

ilink_run() {
  ILINK_DATA_DIR="$BRIDGE" ILINK_HOOK_STATE_DIR="$STATE_DIR" "$PY_BIN" "$CLIENT" "$@"
}

if ! command -v jq >/dev/null 2>&1; then
  echo "ilink-watch: jq not found in PATH" >&2
  exit 1
fi

mkdir -p "$STATE_DIR"
if [ "$DRY" != "1" ]; then
  if [ ! -d "$BRIDGE" ]; then
    mkdir -p -m 700 "$BRIDGE"
  fi
fi

# 跨平台单实例锁 + 驱动互斥锁（先拿锁，再决定是否写心跳）
if [ "${ILINK_WATCH_LOCKED:-0}" != "1" ]; then
  if command -v flock >/dev/null 2>&1; then
    exec 9>"$STATE_DIR/ilink-watch.lock"
    if ! flock -n 9; then
      exit 0
    fi
    exec 8>"$STATE_DIR/ilink-driver.lock"
    if ! flock -n 8; then
      exit 0
    fi
  else
    # Fallback for macOS/BSD without util-linux flock: acquire fcntl locks on
    # fixed fds 8 and 9 in Python so child subshells can close them with 8>&- 9>&-.
    exec "$PY_BIN" - "$STATE_DIR/ilink-watch.lock" "$STATE_DIR/ilink-driver.lock" "$0" "$@" <<'PY'
import fcntl, os, sys
lock1, lock2, script = sys.argv[1], sys.argv[2], sys.argv[3]
rest = sys.argv[4:]
for path, target_fd in ((lock1, 9), (lock2, 8)):
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(0)
    if fd != target_fd:
        os.dup2(fd, target_fd)
        os.close(fd)
    os.set_inheritable(target_fd, True)
os.environ["ILINK_WATCH_LOCKED"] = "1"
os.execv("/usr/bin/env", ["env", "bash", script] + rest)
PY
  fi
fi

PENDING=$STATE_DIR/ilink-pending.json
WARM=$STATE_DIR/ilink-warm.json
RESCAN=$BRIDGE/rescan_notified
POLLLOG=$BRIDGE/poll.log
ALERT=$BRIDGE/alert-state.json

now() { date '+%Y-%m-%d %H:%M:%S'; }
now_epoch() { date +%s; }

trim_poll_log() {
  [ "$DRY" = "1" ] && return 0
  [ -f "$POLLLOG" ] || return 0
  local n
  n=$(wc -l < "$POLLLOG" 2>/dev/null || echo 0)
  if [ "$n" -gt 500 ] 2>/dev/null; then
    tail -n 500 "$POLLLOG" > "$POLLLOG.trim.$$" && mv "$POLLLOG.trim.$$" "$POLLLOG"
  fi
}

log_line() {
  [ "$DRY" = "1" ] && return 0
  echo "[$(now)] $1" >> "$POLLLOG"
  trim_poll_log
}

# 告警状态读写（损坏时保留现场不盲目覆盖为空对象）
astate() {
  [ -f "$ALERT" ] || { echo 0; return 0; }
  jq -r --arg k "$1" '.[$k] // 0' "$ALERT" 2>/dev/null || echo 0
}

aset() {
  [ "$DRY" = "1" ] && return 0
  local k="$1" v="$2" tmp="$ALERT.tmp.$$"
  if [ -f "$ALERT" ]; then
    if ! jq -e 'type == "object"' "$ALERT" >/dev/null 2>&1; then
      local iso="$ALERT.corrupt-$(now_epoch)-$$"
      mv "$ALERT" "$iso" 2>/dev/null || return 0
      log_line "ALERT_STATE_CORRUPT: quarantined $ALERT as $iso"
      jq -n --arg k "$k" --argjson v "$v" '{($k): $v}' > "$tmp" && mv "$tmp" "$ALERT"
      return 0
    fi
    if jq --arg k "$k" --argjson v "$v" '.[$k] = $v' "$ALERT" > "$tmp" 2>/dev/null; then
      mv "$tmp" "$ALERT"
    else
      rm -f "$tmp"
    fi
  else
    if jq -n --arg k "$k" --argjson v "$v" '{($k): $v}' > "$tmp" 2>/dev/null; then
      mv "$tmp" "$ALERT"
    else
      rm -f "$tmp"
    fi
  fi
}

# 实时检查 warm-wait 守候是否仍存活（使用当前时刻，而非长轮询前的旧 NOW）
warm_alive() {
  [ -f "$WARM" ] || return 1
  local cur hb until_n
  cur=$(now_epoch)
  hb=$(jq -r '.heartbeat // 0' "$WARM" 2>/dev/null || echo 0)
  until_n=$(jq -r '.until // 0' "$WARM" 2>/dev/null || echo 0)
  case "$hb" in ''|*[!0-9]*) return 1 ;; esac
  case "$until_n" in ''|*[!0-9]*) return 1 ;; esac
  [ $((cur - hb)) -le 45 ] && [ "$until_n" -gt "$cur" ]
}

# 判断发送者是否在 owner.json 白名单中（兼容 owner_id 与 owner_ids[]）
is_owner_sender() {
  local sender="$1"
  [ -n "$sender" ] || return 1
  [ -f "$BRIDGE/owner.json" ] || return 1
  jq -e --arg s "$sender" '
    type == "object" and (
      (.owner_id // "" | tostring) == $s or
      ((.owner_ids // []) | any((tostring) == $s))
    )
  ' "$BRIDGE/owner.json" >/dev/null 2>&1
}

# 非阻塞触发 typing 指示器（装饰性动作，绝不阻塞提交或唤醒，且先关闭继承锁 fd 8/9 防占锁）
trigger_typing_async() {
  local sender="$1"
  [ "$DRY" = "1" ] && return 0
  if is_owner_sender "$sender"; then
    (
      exec 8>&- 9>&- 2>/dev/null || true
      ilink_run typing "$sender" start >/dev/null 2>&1 || true
    ) &
  fi
}

# 运行带总超时兜底的 poll：优先原生 timeout/gtimeout，缺失时由 Python --timeout 兜底
run_poll_cmd() {
  local err_file="$1"
  local extra_args=("--timeout" "105")
  [ "$DRY" = "1" ] && extra_args+=("--dry-run")
  if command -v timeout >/dev/null 2>&1; then
    timeout 120 "$PY_BIN" "$CLIENT" poll "${extra_args[@]}" 2>"$err_file"
  elif command -v gtimeout >/dev/null 2>&1; then
    gtimeout 120 "$PY_BIN" "$CLIENT" poll "${extra_args[@]}" 2>"$err_file"
  else
    "$PY_BIN" "$CLIENT" poll "${extra_args[@]}" 2>"$err_file"
  fi
}

# 1) 正式运行：开头先补交未完成 commit（补交成功后再刷新心跳，防止 CLI 不兼容/持续失败假活）
if [ "$DRY" != "1" ]; then
  commit_out=$(ilink_run queue commit-pending 2>&1) || {
    log_line "COMMIT_RETRY_FAILED: ${commit_out:0:200}"
    log "commit retry failed, poll skipped this round"
    silent "commit retry pending, poll skipped"
    exit 0
  }
  if [[ "$commit_out" == *CORRUPT* ]]; then
    log_line "QUEUE_CORRUPT_ON_COMMIT: ${commit_out:0:240}"
    log "QUEUE_CORRUPT_ON_COMMIT: ${commit_out:0:240}"
  fi
  touch "$STATE_DIR/ilink-heartbeat"
  rec_out=$(ilink_run queue recover 2>/dev/null || true)
  if [[ "$rec_out" == RECOVERED:* ]]; then
    log "recovered stale processing batch ($rec_out) into pending"
    if [ "$(astate stuck_since)" -eq 0 ]; then
      aset stuck_since $(( $(now_epoch) - 600 ))
    fi
  elif [[ "$rec_out" == PROCESSING_CORRUPT:* ]]; then
    log_line "$rec_out"
    log "$rec_out"
  fi
fi

# 2) 读取统一队列状态（自动清理空 {"msgs":[]}、隔离损坏文件）
if [ "$DRY" = "1" ]; then
  # dry-run 不修改任何队列文件，只只读判断 pending
  pending_cnt=0
  proc_active="false"
  first_sender=""
  pending_age=0
  if [ -s "$PENDING" ] && jq -e 'type == "object" and (.msgs | type == "array")' "$PENDING" >/dev/null 2>&1; then
    pending_cnt=$(jq '.msgs | length' "$PENDING" 2>/dev/null || echo 0)
    first_sender=$(jq -r '.msgs[0].from_user_id // empty' "$PENDING" 2>/dev/null || true)
  fi
else
  qjson=$(ilink_run queue status 2>/dev/null || echo '{}')
  pending_cnt=$(printf '%s' "$qjson" | jq -r '.pending_count // 0' 2>/dev/null || echo 0)
  proc_active=$(printf '%s' "$qjson" | jq -r '.processing_active // false' 2>/dev/null || echo false)
  first_sender=$(printf '%s' "$qjson" | jq -r '.first_sender // empty' 2>/dev/null || true)
  pending_age=$(printf '%s' "$qjson" | jq -r '.pending_age // 0' 2>/dev/null || echo 0)
  corrupt_info=$(printf '%s' "$qjson" | jq -r '(.corrupt // []) | join("; ")' 2>/dev/null || true)
  if [ -n "$corrupt_info" ]; then
    log_line "QUEUE_CORRUPT: $corrupt_info"
    log "QUEUE_CORRUPT: $corrupt_info"
  fi
fi

# 3) 若已有已提交的 pending 队列等待处理：先消化队列，不再叠加新 poll
if [ "${pending_cnt:-0}" -gt 0 ] 2>/dev/null; then
  NOW=$(now_epoch)
  if [ "$proc_active" = "true" ]; then
    # 已有活跃 worker 持有有效租约：不另起第二个 worker 避免互盖，
    # 原 worker 发送前会通过 `ilink.py queue merge` 合并吸收。
    log "processing active, $pending_cnt pending left for merge"
    silent "processing active, pending left for merge"
    exit 0
  fi
  if warm_alive; then
    log "warm worker on duty, $pending_cnt pending left to it"
    silent "warm worker on duty"
    exit 0
  fi
  log "pending $pending_cnt messages waiting"
  trigger_typing_async "$first_sender"
  stuck_since=$(astate stuck_since)
  if [ "$stuck_since" -eq 0 ] && [ "${pending_age:-0}" -ge 600 ] 2>/dev/null; then
    stuck_since=$((NOW - pending_age))
    aset stuck_since "$stuck_since"
  fi
  stuck_last=$(astate stuck_last)
  stuck_alert=false
  stuck_minutes=0
  if [ "$stuck_since" -gt 0 ] && [ $((NOW - stuck_since)) -ge 600 ] \
     && [ $((NOW - stuck_last)) -ge 3600 ]; then
    stuck_alert=true
    stuck_minutes=$(( (NOW - stuck_since) / 60 ))
    aset stuck_last "$NOW"
  fi
  payload=$(jq -nc \
    --argjson count "$pending_cnt" \
    --arg pending_file "$PENDING" \
    --argjson stuck_alert "$stuck_alert" \
    --argjson stuck_minutes "$stuck_minutes" \
    'if $stuck_alert then {count: $count, pending_file: $pending_file, stuck_alert: true, stuck_minutes: $stuck_minutes}
     else {count: $count, pending_file: $pending_file} end')
  if [ "$DRY" = "1" ]; then
    silent "dry-run: would wake pending_wechat_messages ($pending_cnt)"
  else
    wake "pending_wechat_messages" "$payload"
  fi
  exit 0
fi

# 4) 执行一次长轮询（捕获 stderr 诊断摘要）
poll_err_file=$(mktemp "${TMPDIR:-/tmp}/ilink-poll-err.XXXXXX")
trap 'rm -f "$poll_err_file"' EXIT

poll_rc=0
out=$(ILINK_DATA_DIR="$BRIDGE" ILINK_HOOK_STATE_DIR="$STATE_DIR" run_poll_cmd "$poll_err_file") || poll_rc=$?
err_snippet=$(head -c 200 "$poll_err_file" 2>/dev/null | tr '\n' ' ' || true)
NOW=$(now_epoch)

if [[ "$out" == TOKEN_STALE* ]]; then
  silent "token stale, backoff in progress"
  exit 0
fi

if [[ "$out" == NO_TOKEN* ]] || [[ "$out" == TOKEN_EXPIRED* ]]; then
  exp_since=$(astate exp_since)
  exp_last=$(astate exp_last)
  if [ "$exp_since" -eq 0 ]; then
    aset exp_since "$NOW"
    aset exp_last "$NOW"
    if [ "$DRY" != "1" ]; then
      touch "$RESCAN"
      wake "token_expired" "{}"
    else
      silent "dry-run: would set expiry state and wake token_expired"
    fi
  elif [ $((NOW - exp_last)) -ge 3600 ]; then
    aset exp_last "$NOW"
    if [ "$DRY" != "1" ]; then
      payload=$(jq -nc --argjson hours "$(( (NOW - exp_since) / 3600 ))" '{repeat: true, hours: $hours}')
      wake "token_expired" "$payload"
    else
      silent "dry-run: would repeat token_expired alert"
    fi
  else
    silent "token expired, repeat alert throttled"
  fi
  exit 0
fi

if [ "$poll_rc" -ne 0 ] || [[ "$out" == POLL_ERROR* ]] || [[ "$out" == NO_OWNER* ]] || [[ "$out" == OWNER_CORRUPT* ]] \
   || ! printf '%s' "$out" | jq -e 'type == "object" and (.msgs | type == "array")' >/dev/null 2>&1; then
  diag="${out:-POLL_CRASH:empty-output} (rc=$poll_rc${err_snippet:+, stderr=$err_snippet})"
  log_line "${diag:0:300}"
  err_since=$(astate err_since)
  if [ "$err_since" -eq 0 ]; then
    aset err_since "$NOW"
    err_since=$NOW
  fi
  err_last=$(astate err_last)
  err_dur=$((NOW - err_since))
  if [ "$err_dur" -ge 600 ] && { [ "$err_last" -eq 0 ] || [ $((NOW - err_last)) -ge 3600 ]; }; then
    aset err_last "$NOW"
    if [ "$DRY" != "1" ]; then
      payload=$(jq -nc --argjson minutes "$((err_dur / 60))" --arg detail "${diag:0:120}" \
        '{minutes: $minutes, detail: $detail}')
      wake "poll_failing" "$payload"
    else
      silent "dry-run: would wake poll_failing"
    fi
  else
    silent "poll error"
  fi
  exit 0
fi

# 5) 轮询成功：统一清理已恢复的异常状态（同时清 token 与 poll_error 防止残留）
recovered_json=""
exp_since=$(astate exp_since)
err_since=$(astate err_since)
err_last=$(astate err_last)

if [ "$proc_active" != "true" ] && [ "$(astate stuck_since)" -gt 0 ]; then
  aset stuck_since 0
  aset stuck_last 0
fi
if [ "$exp_since" -gt 0 ]; then
  recovered_json=$(jq -nc --arg kind "token" --argjson minutes "$(( (NOW - exp_since) / 60 ))" \
    '{kind: $kind, minutes: $minutes}')
  aset exp_since 0
  aset exp_last 0
  [ "$DRY" != "1" ] && rm -f "$RESCAN"
fi
if [ "$err_since" -gt 0 ]; then
  if [ -z "$recovered_json" ] && [ "$err_last" -gt 0 ]; then
    recovered_json=$(jq -nc --arg kind "poll_error" --argjson minutes "$(( (NOW - err_since) / 60 ))" \
      '{kind: $kind, minutes: $minutes}')
  fi
  aset err_since 0
  aset err_last 0
fi

cnt=$(printf '%s' "$out" | jq '.msgs | length' 2>/dev/null || echo 0)
commit_json=$(printf '%s' "$out" | jq -c '.commit // empty' 2>/dev/null || true)

if [ "${cnt:-0}" -gt 0 ] 2>/dev/null; then
  if [ "$DRY" = "1" ]; then
    silent "dry-run: $cnt messages fetched, left uncommitted for live poll"
    exit 0
  fi
  # 两阶段安全落盘：先带内嵌 commit 原子入队，再立即提交并清除内嵌 commit
  enq_payload=$(printf '%s' "$out" | jq -c '{msgs: .msgs, commit: .commit}')
  if ! printf '%s' "$enq_payload" | ilink_run queue enqueue >/dev/null 2>&1; then
    log_line "QUEUE_ENQUEUE_FAILED: failed to enqueue $cnt messages"
    silent "enqueue failed"
    exit 0
  fi
  log "received $cnt messages"
  if ! commit_out=$(ilink_run queue commit-pending 2>&1); then
    log_line "COMMIT_FAILED: ${commit_out:0:200}; kept embedded in pending for next round"
    silent "commit failed, batch held until committed"
    exit 0
  fi
  sender=$(printf '%s' "$out" | jq -r '.msgs[0].from_user_id // empty' 2>/dev/null || true)
  trigger_typing_async "$sender"

  if [ -z "$recovered_json" ] && { [ "$proc_active" = "true" ] || warm_alive; }; then
    log "active/warm worker on duty, $cnt new message(s) left to it"
    silent "active/warm worker on duty"
    exit 0
  fi
  if [ -n "$recovered_json" ]; then
    payload=$(jq -nc --argjson count "$cnt" --arg pending_file "$PENDING" \
      --argjson recovered "$recovered_json" \
      '{count: $count, pending_file: $pending_file, recovered: $recovered}')
  else
    payload=$(jq -nc --argjson count "$cnt" --arg pending_file "$PENDING" \
      '{count: $count, pending_file: $pending_file}')
  fi
  wake "new_wechat_messages" "$payload"
  exit 0
fi

# 无新业务消息：提交过滤/空轮询的 cursor 与 seen
if [ "$DRY" != "1" ] && [ -n "$commit_json" ]; then
  if ! printf '%s' "$commit_json" | ilink_run commit >/dev/null 2>&1; then
    ctmp="$STATE_DIR/ilink-commit-pending.json.tmp.$$"
    printf '%s' "$commit_json" > "$ctmp" && mv "$ctmp" "$STATE_DIR/ilink-commit-pending.json"
    log_line "COMMIT_FAILED: empty-batch commit saved to ilink-commit-pending.json"
  fi
fi

if [ -n "$recovered_json" ]; then
  if [ "$DRY" != "1" ]; then
    wake "recovered" "$recovered_json"
  else
    silent "dry-run: would wake recovered"
  fi
else
  silent "no new messages"
fi
