#!/usr/bin/env bash
# Collection loop: the calls since FROM, every outcome since OUTCOMES_FROM; after every stretch a replay
# and a new served copy; and the same again once a day. It is the service `rupe-loop`: docs/deploy-spider1.md.
#
#   scripts/collect_loop.sh [FROM=2026-04-01] [extra `rupe collect` options, e.g. --accept-missing-robots]
#
# Stop it and start it again at any time: what is done and what is queued is in $RUPE_DATA_DIR/collector.db.
# It stops for good when the site blocks it three times in a row, when robots.txt or the disk limit refuse the
# run, or after eight failures in a row. It never works around a block. With RUPE_HOLD=1 (in the container, which
# Docker starts again after a reboot) "for good" is a file, logs/loop.stopped: nothing runs until somebody removes it.
set -uo pipefail

FROM="${1:-2026-04-01}"
shift || true
OUTCOMES_FROM="${RUPE_OUTCOMES_FROM-2026-01-01}"     # empty: do not read the list of outcomes
DATA_DIR="${RUPE_DATA_DIR:-data}"
STRETCH="${RUPE_STRETCH:-2000}"            # requests between two replays, about three hours
TROUBLE_SLEEP="${RUPE_TROUBLE_SLEEP:-900}"
DAY_SLEEP="${RUPE_DAY_SLEEP:-86400}"
LOG="$DATA_DIR/logs/collect.log"
STATE="$DATA_DIR/logs/loop.state"          # "<state> <since, or until when> <text>", read by `rupe collect --status`
STOPPED="$DATA_DIR/logs/loop.stopped"
LOG_MAX_BYTES="${RUPE_LOG_MAX_BYTES:-10000000}"
RUPE="${RUPE_CMD:-rupe}"
mkdir -p "$DATA_DIR/logs"

exec 9>"$DATA_DIR/collect_loop.lock"
flock -n 9 || { echo "another collection loop is running" >&2; exit 4; }

log() {
  [ "$(stat -c %s "$LOG" 2>/dev/null || echo 0)" -lt "$LOG_MAX_BYTES" ] || mv -f "$LOG" "$LOG.1"
  while IFS= read -r line; do echo "$(date '+%F %T') $line" | tee -a "$LOG"; done <<<"$*"
}

state() {      # state, seconds from now, text
  echo "$1 $(($(date +%s) + $2)) $3" > "$STATE.part" && mv -f "$STATE.part" "$STATE"
}

rest() {       # seconds, why
  state sleeping "$1" "$2"
  log "$2; sleeping ${1}s"
  sleep "$1"
}

hold() {
  state stopped 0 "$1"
  while [ -e "$STOPPED" ]; do sleep 60; done
  log "$STOPPED was removed: going on"
}

stop() {       # exit status, why
  log "STOP: $2"
  state stopped 0 "$2"
  [ -n "${RUPE_HOLD:-}" ] || exit "$1"
  echo "$(date '+%F %T') $2" > "$STOPPED" || { log "cannot write $STOPPED: nothing runs until the container starts again"; exec sleep infinity; }
  hold "$2"
  failures=0
}

failures=0
[ -z "${RUPE_HOLD:-}" ] || [ ! -e "$STOPPED" ] || { log "$STOPPED exists: nothing runs"; hold "$(head -n 1 "$STOPPED")"; }

# The new pages into the database and into the copy that the query server reads. A failure here does not stop the collection.
load() {
  state loading 0 "replay and publish"
  log "$($RUPE replay 9>&- 2>&1 | tail -n 3)"
  if [ -n "${RUPE_PUBLISH:-}" ]; then
    log "$($RUPE export-ruts 9>&- 2>&1 | tail -n 1)"
    log "$($RUPE publish 9>&- 2>&1 | tail -n 1)"
  fi
}

# Some steps of `rupe collect` until nothing is left, loading after each stretch. First argument: the first day.
collect() {
  local code from="$1"
  shift
  while true; do
    log "collect from $from $*"
    state collecting 0 "from $from $*"
    $RUPE collect --start --from "$from" --max-requests "$STRETCH" "$@" 9>&- > "$DATA_DIR/logs/collect.last" 2>&1
    code=$?
    tail -n 40 "$DATA_DIR/logs/collect.last" | tee -a "$LOG"       # its lines carry their own time
    case "$code" in 4|6) ;; *) load ;; esac
    case "$code" in
      0) failures=0; return 0 ;;
      5) failures=0 ;;
      # collector.db remembers the blocks and refuses to run (6, without a request) until 2, 12 or 48 hours have passed
      3|6) rest "${RUPE_BLOCK_SLEEP:-1800}" "blocked by the site: $(grep -o 'next run in [^)]*\|nothing may run before [^"]*' "$DATA_DIR/logs/collect.last" | tail -n 1)" ;;
      7) stop 3 "blocked three times in a row or more" ;;
      4) stop 4 "refused to run: $(tail -n 1 "$DATA_DIR/logs/collect.last")" ;;
      *) failures=$((failures + 1))
         if [ "$failures" -ge 8 ]; then stop 2 "$failures failures in a row"; continue; fi
         rest "$TROUBLE_SLEEP" "trouble (exit $code)" ;;
    esac
  done
}

log "loop start: calls from $FROM, outcomes from ${OUTCOMES_FROM:-never}, $STRETCH requests per stretch"
while true; do
  collect "$FROM" --steps new "$@"
  if [ -n "$OUTCOMES_FROM" ]; then
    collect "$OUTCOMES_FROM" --steps outcomes "$@"
    collect "$OUTCOMES_FROM" --steps new "$@"       # the calls of before FROM: with their outcomes here, few are left
  fi
  [ -z "${RUPE_ONCE:-}" ] || { log "RUPE_ONCE is set: end"; exit 0; }
  rest "$DAY_SLEEP" "up to date"
done
