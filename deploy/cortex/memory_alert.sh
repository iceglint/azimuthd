#!/usr/bin/env bash
# memory_alert.sh — system-wide memory pressure alert
#
# Trigger:    swap used > $SWAP_THRESHOLD_MB (default 100)
# Frequency:  cron */1 * * * *   (1 min)
# Cooldown:   $COOLDOWN_SECONDS (default 1800 = 30 min) — only one alert per window
# Channel:    canonical QQ ordinary outbound API from current Cortex config
# Local log:  $LOG_FILE (always written, even if IM call fails)
#
# Config:     /etc/cortex/memory-alert.env  (sourced if exists, mode 0600)
#               GATEWAY_URL=http://127.0.0.1:9888
#               API_PROXY_KEY=...
#               CHAT_ID=YOUR_GROUP_ID
#               SWAP_THRESHOLD_MB=100
#               COOLDOWN_SECONDS=1800
#               LOG_FILE=/var/log/cortex/memory-alert.log
#               STATE_FILE=/tmp/memory_alert_last.timestamp
#
# Plan: im-relay/.sisyphus/plans/2026-04-27-memory-governance.md (task 3)

set -uo pipefail

CONFIG_FILE="${MEMORY_ALERT_CONFIG:-/etc/cortex/memory-alert.env}"
if [[ -r "$CONFIG_FILE" ]]; then
  # shellcheck disable=SC1090
  source "$CONFIG_FILE"
fi

GATEWAY_URL="${GATEWAY_URL:-http://127.0.0.1:9888}"
API_PROXY_KEY="${API_PROXY_KEY:-}"
CHAT_ID="${CHAT_ID:?configure CHAT_ID}"
SWAP_THRESHOLD_MB="${SWAP_THRESHOLD_MB:-100}"
COOLDOWN_SECONDS="${COOLDOWN_SECONDS:-1800}"
LOG_FILE="${LOG_FILE:-/var/log/cortex/memory-alert.log}"
STATE_FILE="${STATE_FILE:-/tmp/memory_alert_last.timestamp}"
ATTEMPT_STATE_FILE="${ATTEMPT_STATE_FILE:-/var/log/cortex/memory-alert-attempt.bucket}"
CORTEX_CONFIG="${CORTEX_CONFIG:-/srv/cortex/config.json}"

mkdir -p "$(dirname "$LOG_FILE")" 2>/dev/null || true

log() {
  printf '%s | %s\n' "$(date -Iseconds)" "$*" >> "$LOG_FILE"
}

# ── Read memory ──────────────────────────────────────────
read_meminfo() {
  awk '
    /^MemTotal:/      { total=$2 }
    /^MemAvailable:/  { avail=$2 }
    /^MemFree:/       { free=$2  }
    /^SwapTotal:/     { stot=$2  }
    /^SwapFree:/      { sfree=$2 }
    END {
      used  = total - avail
      sused = stot  - sfree
      printf "%d %d %d %d %d %d\n", total, used, free, avail, stot, sused
    }
  ' /proc/meminfo
}

read -r MEM_TOTAL_KB MEM_USED_KB MEM_FREE_KB MEM_AVAIL_KB SWAP_TOTAL_KB SWAP_USED_KB \
  < <(read_meminfo)

SWAP_USED_MB=$(( SWAP_USED_KB / 1024 ))

if (( SWAP_USED_MB <= SWAP_THRESHOLD_MB )); then
  exit 0
fi

# ── Cooldown ─────────────────────────────────────────────
now=$(date +%s)
if [[ -r "$STATE_FILE" ]]; then
  last=$(cat "$STATE_FILE" 2>/dev/null || echo 0)
  last=${last//[^0-9]/}
  : "${last:=0}"
  if (( now - last < COOLDOWN_SECONDS )); then
    log "SUPPRESSED swap_used_mb=$SWAP_USED_MB (cooldown ${COOLDOWN_SECONDS}s, last=$last now=$now)"
    exit 0
  fi
fi

# A delivery period is closed before network I/O. Unknown/rejected outcomes are
# not replayed within the same period; the next period represents current state.
bucket=$(( now / COOLDOWN_SECONDS ))
if [[ -r "$ATTEMPT_STATE_FILE" ]]; then
  attempted=$(cat "$ATTEMPT_STATE_FILE" 2>/dev/null || echo -1)
  attempted=${attempted//[^0-9]/}
  : "${attempted:=-1}"
  if [[ "$attempted" == "$bucket" ]]; then
    log "SUPPRESSED already_attempted_bucket=$bucket swap_used_mb=$SWAP_USED_MB"
    exit 0
  fi
fi
attempt_tmp="${ATTEMPT_STATE_FILE}.$$"
printf '%s' "$bucket" > "$attempt_tmp" && mv -f "$attempt_tmp" "$ATTEMPT_STATE_FILE"

# ── Build message ────────────────────────────────────────
mb() { printf '%d' $(( $1 / 1024 )); }

TOP5=$(ps -eo pid,rss,comm --sort=-rss --no-headers \
       | awk 'NR<=5 { printf "  %d. pid=%s rss=%d MB %s\n", NR, $1, int($2/1024), $3 }')

MSG="[memory-alert] swap used = ${SWAP_USED_MB} MB (threshold ${SWAP_THRESHOLD_MB} MB)
mem MB total/used/free/available = $(mb $MEM_TOTAL_KB)/$(mb $MEM_USED_KB)/$(mb $MEM_FREE_KB)/$(mb $MEM_AVAIL_KB)
swap MB total/used = $(mb $SWAP_TOTAL_KB)/${SWAP_USED_MB}
top 5 RSS:
${TOP5}
host=$(hostname) ts=$(date -Iseconds)"

# ── Send through canonical ordinary outbound ─────────────
QQBOT_BASE_URL=$(jq -er '(.providers.qq.base_url // .qqbot_base_url) | select(type == "string" and length > 0)' "$CORTEX_CONFIG" 2>/dev/null || true)
if [[ -z "$QQBOT_BASE_URL" || ! "$CHAT_ID" =~ ^[0-9]+$ ]]; then
  log "ALERT_FAIL swap_used_mb=$SWAP_USED_MB config=invalid"
  exit 0
fi
PAYLOAD=$(jq -nc --arg m "$MSG" --argjson c "$CHAT_ID" '{target:{type:"group",id:$c},message:$m}')

http_code=$(curl --noproxy '*' -sS -o /tmp/memory_alert_resp.$$ -w '%{http_code}' \
  --max-time 10 \
  -X POST \
  -H "Content-Type: application/json" \
  -d "$PAYLOAD" \
  "${QQBOT_BASE_URL%/}/api/outbound/send" || echo 000)

resp=$(cat /tmp/memory_alert_resp.$$ 2>/dev/null || true)
rm -f /tmp/memory_alert_resp.$$

confirmed=$(jq -r --arg c "$CHAT_ID" '
  (.status == "ok") and
  (.outcome == "confirmed") and
  (.target.type == "group") and
  ((.target.id | tostring) == $c) and
  ((.message_id // "" | tostring | length) > 0)
' <<<"$resp" 2>/dev/null || echo false)

if [[ "$http_code" =~ ^2 && "$confirmed" == "true" ]]; then
  printf '%s' "$now" > "$STATE_FILE"
  log "ALERT_SENT swap_used_mb=$SWAP_USED_MB http=$http_code outcome=confirmed"
else
  # The period stays closed: no blind retry or historical replay.
  log "ALERT_FAIL swap_used_mb=$SWAP_USED_MB http=$http_code outcome=unknown_or_rejected"
fi

# Always emit summary line for offline forensics.
log "SAMPLE swap_used_mb=$SWAP_USED_MB mem_used_mb=$(mb $MEM_USED_KB) mem_avail_mb=$(mb $MEM_AVAIL_KB)"
