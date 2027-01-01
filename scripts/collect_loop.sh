#!/usr/bin/env bash
# Collection loop: the new days first, then the calls without outcome and the missing lines, a replay after every
# stretch, and the same again once a day. NOT started by anything: see docs/plan.md.
#
#   scripts/collect_loop.sh [FROM=2026-04-13] [extra `rupe collect` options, e.g. --accept-missing-robots]
#
# Stop it and start it again at any time: what is done and what is queued is in $RUPE_DATA_DIR/collector.db.
# It ends by itself when the site blocks it three times in a row, when robots.txt or the disk limit refuse the
# run, or after eight failures in a row. It never works around a block.
set -uo pipefail

FROM="${1:-2026-04-13}"
shift || true
DATA_DIR="${RUPE_DATA_DIR:-data}"
STRETCH="${RUPE_STRETCH:-2000}"            # requests between two replays, about three hours
TROUBLE_SLEEP="${RUPE_TROUBLE_SLEEP:-900}"
DAY_SLEEP="${RUPE_DAY_SLEEP:-86400}"
LOG="$DATA_DIR/logs/collect.log"
LOG_MAX_BYTES="${RUPE_LOG_MAX_BYTES:-10000000}"
RUPE="${RUPE_CMD:-rupe}"
mkdir -p "$DATA_DIR/logs"

exec 9>"$DATA_DIR/collect_loop.lock"
flock -n 9 || { echo "another collection loop is running" >&2; exit 4; }

log() {
  [ "$(stat -c %s "$LOG" 2>/dev/null || echo 0)" -lt "$LOG_MAX_BYTES" ] || mv -f "$LOG" "$LOG.1"
  while IFS= read -r line; do echo "$(date '+%F %T') $line" | tee -a "$LOG"; done <<<"$*"
}

blocks=0 failures=0

# One step of `rupe collect` until nothing is left, with a replay after each stretch.
collect() {
  local code seconds
  while true; do
    log "collect $*"
    $RUPE collect --start --from "$FROM" --max-requests "$STRETCH" "$@" 9>&- > "$DATA_DIR/logs/collect.last" 2>&1
    code=$?
    tail -n 40 "$DATA_DIR/logs/collect.last" | tee -a "$LOG"       # its lines carry their own time
    if [ "$code" -ne 4 ]; then
      log "$($RUPE replay 9>&- 2>&1 | tail -n 3)"
    fi
    case "$code" in
      0) blocks=0 failures=0; return 0 ;;
      5) blocks=0 failures=0 ;;
      3) blocks=$((blocks + 1))
         if [ "$blocks" -ge 3 ]; then log "STOP: blocked $blocks times in a row"; exit 3; fi
         # the command itself refuses to run before the time it printed
         seconds=$((blocks == 1 ? ${RUPE_BLOCK_SLEEP:-7500} : ${RUPE_BLOCK_SLEEP:-7500} * 6))
         log "blocked by the site; sleeping ${seconds}s"; sleep "$seconds" ;;
      4) log "STOP: refused to run"; exit 4 ;;
      *) failures=$((failures + 1))
         if [ "$failures" -ge 8 ]; then log "STOP: $failures failures in a row"; exit 2; fi
         log "trouble (exit $code); sleeping ${TROUBLE_SLEEP}s"; sleep "$TROUBLE_SLEEP" ;;
    esac
  done
}

log "loop start: from $FROM, $STRETCH requests per stretch"
while true; do
  collect --steps new "$@"
  collect --steps open,lines "$@"
  [ -z "${RUPE_ONCE:-}" ] || { log "RUPE_ONCE is set: end"; exit 0; }
  log "up to date; sleeping ${DAY_SLEEP}s"
  sleep "$DAY_SLEEP"
done
