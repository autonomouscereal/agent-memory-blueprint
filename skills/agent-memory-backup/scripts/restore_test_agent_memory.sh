#!/usr/bin/env bash
# restore_test_agent_memory.sh 1.1.0 - weekly full restore test of the one verified agent_memory backup.
#
# The rule (2026-10-28): the live DB plus exactly one backup proven restorable. This test restores the dump named by
# DEST_ROOT/latest_backup_id.txt into a throwaway container (the live container's image, no network, CPUS cores,
# MEMORY memory), counts every restored table exactly, compares the id-keyed tables with the live DB in a read-only
# transaction, writes a JSON result, then removes the container and its disk image.
#
# Disk: the staging drive (STAGING_DRIVE) may be exFAT, which has no Unix owners or modes, so Postgres cannot keep a
# data directory on it directly. The data directory is an ext4 image on that drive, loop-mounted with direct I/O (no
# host page cache). Space: the nightly backup stages its dump there and needs (dump size + 15 %) + LOCAL_MIN_FREE_KB
# (60 GiB) free. This test refuses to start unless that much is still free after its image exists, so even a leaked
# image cannot fail the nightly's preflight. It also holds the nightly's lock (backup-v2.lock) for its whole run, and
# cron starts it at a quiet hour under a 6 h limit, so the two never run at the same time.
# Serving: when SERVING_UNIT names a systemd unit whose journal logs "done: N tokens in N s (R tok/s)" lines (a local
# inference server), the test stops early (status "aborted") if that service's speed falls below WATCH_FRACTION of
# its 24-hour median, measured as the median of at least 4 answers of 100+ tokens over the last 20 minutes.
# 1.0.3 (2026-11-24): the machine's own values (DEST_ROOT, STAGING_DRIVE, SERVING_UNIT) come from
# agent-memory-backup.env beside this script, the backup job's env file, by the same rules as backup_agent_memory_pg.sh.
# 1.1.0 (2026-12-02): agent_memory_events and agent_memory_payload_archives are compared id by id, not by count. A
# capture adapter that writes into them (the Family AI capture, PURGE_* below) deletes its own old event and archive
# rows whenever it delivers a source again, so live can hold fewer of the dumped ids than the dump. An id the dump has
# and live no longer has passes only when the adapter owned it (in the dump: an event of PURGE_EVENT_TYPE and
# PURGE_SOURCE named by PURGE_LINKS_TABLE, or an archive of such an event) and live has no link to that event any more,
# which is what the adapter's purge leaves; any other deleted id fails. An id live has at or under the restored maximum
# that the dump lacks fails, unless live created it within IN_FLIGHT_SECONDS before the dump started (its transaction
# was still open when pg_dump took its snapshot). The manifest counts are read a few seconds before pg_dump starts, so a
# restore under them passes only when the adapter's receipts in the dump (PURGE_RECEIPTS_TABLE, receipt.purged) record
# at least that many purges since the backup started. The other core tables keep the exact count.
# 1.2.0 (2026-12-02): a backup made with SPLIT_TABLE (backup_agent_memory_pg.sh 3.5.0) is a pair. The test hashes the
# main dump and the part its manifest names, restores the main dump and then the part's data, and checks the restored
# table against the part's manifest: the same rows and fingerprint, and (SPLIT_PAYLOAD_SHA_COLUMNS) every value's
# SHA-256 equal to its stored hash. The space rule counts the part in the nightly's need only when the live table's
# fingerprint already differs from the part's (then the next nightly dumps a new part).
# The serving watch pauses the restore instead of stopping the test: while the service is slow the restore
# container is frozen (docker pause stops pg_restore and the server process it drives), and it is thawed when the
# check clears. With SERVING_LOG_DB (a database in the live container holding the inference gate's request_log) the
# check counts only answers of 100+ tokens that ran alone (no other request of the service writing at the same time)
# and read under SERVING_ANEW_MAX prompt tokens anew, against a median of such answers from the SERVING_BASELINE_SECONDS
# before the test started. Over 11-24..12-02, answers that ran alone were under 35 tok/s 1.1 % of the time, and those
# that shared the engine with others 14-51 %, whatever their context length. RESTORE_TIMEOUT_SECONDS counts only the
# time pg_restore runs; the restore stops TEST_LIMIT_RESERVE_SECONDS before TEST_LIMIT_SECONDS (the cron's limit).
# 1.3.0 (2026-12-02): the space rule counts the image and the next nightly's need one after the other, not together:
# the test starts when the drive has room for its image plus LOCAL_MIN_FREE_KB now, and for the nightly's need once the
# image is gone. That holds because the image never meets the nightly: the test holds backup-v2.lock until its cleanup
# has deleted the image, and the nightly takes that lock with flock -n. Cleanup runs on every exit the script sees
# (pass, fail, aborted, a signal); for the one it cannot see (SIGKILL, such as the cron's timeout --kill-after) a
# guardian outside the cron's process group waits for the run to end and removes what a run marker shows it left. If a
# machine crash leaves the image anyway, the nightly's own preflight refuses for lack of room and keeps the previous
# backup, and the next test removes the marked leftovers before it starts.
#
#   restore_test_agent_memory.sh plan    space math and the steps, changes nothing
#   restore_test_agent_memory.sh run     the test (exit 0 pass, 1 fail, 2 stopped while paused for serving, 75 lock busy)
set -Eeuo pipefail

VERSION="1.3.0"

# Same rules as load_env_file in backup_agent_memory_pg.sh: KEY=VALUE lines, the environment wins over the file.
load_env_file() {
  local env_file="$1" env_line env_key env_value env_n=0
  [[ -f "$env_file" ]] || return 0
  while IFS= read -r env_line || [[ -n "$env_line" ]]; do
    env_n=$((env_n + 1))
    env_line="${env_line%$'\r'}"
    [[ "$env_line" =~ ^[[:space:]]*(#|$) ]] && continue
    if [[ ! "$env_line" =~ ^[[:space:]]*(export[[:space:]]+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
      printf 'WARN: %s line %s is not KEY=VALUE; ignored\n' "$env_file" "$env_n" >&2
      continue
    fi
    env_key="${BASH_REMATCH[2]}"; env_value="${BASH_REMATCH[3]}"
    [[ -n "${!env_key+set}" ]] && continue
    if [[ "$env_value" =~ ^\"(.*)\"$ || "$env_value" =~ ^\'(.*)\'$ ]]; then env_value="${BASH_REMATCH[1]}"; fi
    printf -v "$env_key" '%s' "$env_value"
  done < "$env_file"
}
BACKUP_ENV_FILE="${AGENT_MEMORY_BACKUP_ENV:-$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/agent-memory-backup.env}"
load_env_file "$BACKUP_ENV_FILE"

MOUNTPOINT="${MOUNTPOINT:-/mnt/nas}"
DEST_ROOT="${DEST_ROOT:-$MOUNTPOINT/backups/agent-memory-postgres}"
LIVE_CONTAINER="${LIVE_CONTAINER:-agent-memory-postgres}"
# The drive that holds the nightly's LOCAL_STAGING: the image goes there, and the space math reads its free space.
STAGING_DRIVE="${STAGING_DRIVE:-$HOME}"
IMAGE_FILE="${IMAGE_FILE:-$STAGING_DRIVE/agent-memory-restore-test.ext4}"
MOUNT_DIR="${MOUNT_DIR:-/mnt/agent-memory-restore-test}"
STATE_DIR="${STATE_DIR:-$HOME/agent-memory-backup/state}"
LOCK_FILE="${LOCK_FILE:-$HOME/agent-memory-backup/backup-v2.lock}"
LOCK_WAIT_SECONDS="${LOCK_WAIT_SECONDS:-10800}"
RESTORE_TIMEOUT_SECONDS="${RESTORE_TIMEOUT_SECONDS:-18000}"
LOCAL_MIN_FREE_KB="${LOCAL_MIN_FREE_KB:-62914560}"
SIZE_HEADROOM_PERCENT="${SIZE_HEADROOM_PERCENT:-15}"
IMAGE_EXTRA_GIB="${IMAGE_EXTRA_GIB:-8}"
CPUS="${CPUS:-2}"
MEMORY="${MEMORY:-10g}"
WATCH_FRACTION="${WATCH_FRACTION:-0.70}"
SERVING_UNIT="${SERVING_UNIT:-}"
CORE_TABLES="public.agent_memory_events public.agent_memory_payload_archives agent_coordination.events agent_coordination.messages"
# Core tables compared id by id (1.1.0); the other core tables must match exactly.
KEYED_TABLES="public.agent_memory_events public.agent_memory_payload_archives"
# The capture adapter whose own deletes are expected: its link table (source_key, event_id, archive_id, ...), its
# receipts (created_at, receipt jsonb with purged.events / purged.archives), and the event_type and source it writes.
PURGE_LINKS_TABLE="${PURGE_LINKS_TABLE:-public.family_ai_capture_v3_native_links}"
PURGE_RECEIPTS_TABLE="${PURGE_RECEIPTS_TABLE:-public.family_ai_capture_v3_receipts}"
PURGE_EVENT_TYPE="${PURGE_EVENT_TYPE:-family_ai_source_capture}"
PURGE_SOURCE="${PURGE_SOURCE:-family_ai_own_install_scoped_adapter}"
# A row live created this long before the dump started may still have been uncommitted at pg_dump's snapshot.
IN_FLIGHT_SECONDS="${IN_FLIGHT_SECONDS:-900}"
# 1.2.0: the split part (the same values as backup_agent_memory_pg.sh reads), and the columns that hold each value
# and its hex SHA-256 ("payload chunk_sha256"; empty skips that check).
SPLIT_TABLE="${SPLIT_TABLE:-}"
SPLIT_FINGERPRINT_COLUMNS="${SPLIT_FINGERPRINT_COLUMNS:-}"
SPLIT_PAYLOAD_SHA_COLUMNS="${SPLIT_PAYLOAD_SHA_COLUMNS:-}"
# 1.2.0 serving watch: the request log's database in the live container (empty: SERVING_UNIT's journal, every answer
# of 100+ tokens counted), its service name, the cut on tokens read anew, the baseline window, the check interval.
SERVING_LOG_DB="${SERVING_LOG_DB:-}"
SERVING_LOG_SERVICE="${SERVING_LOG_SERVICE:-strata}"
SERVING_ANEW_MAX="${SERVING_ANEW_MAX:-16000}"
SERVING_BASELINE_SECONDS="${SERVING_BASELINE_SECONDS:-7200}"
WATCH_INTERVAL_SECONDS="${WATCH_INTERVAL_SECONDS:-60}"
# The cron line's limit (timeout 21600) and the time kept back from it for the comparison and cleanup.
TEST_LIMIT_SECONDS="${TEST_LIMIT_SECONDS:-21600}"
TEST_LIMIT_RESERVE_SECONDS="${TEST_LIMIT_RESERVE_SECONDS:-1800}"

STAMP="$(date -u '+%Y%m%dT%H%M%SZ')"
NAME="agent-memory-restore-test-$STAMP"
LOOP_DEV=""
CONTAINER_STARTED=0
CONTAINER_PAUSED=0
MOUNTED=0
IMAGE_CREATED=0
WORK_TMP=""
PART_ID=""
PART_DUMP=""
PART_MANIFEST=""
PART_BYTES=0
PART_FP=""
PART_ROWS=""
PART_NEED_KB=0
PART_CHANGED=""
# 1.3.0: this run's marker (name, image, mount point, pid) while it has things to clean up; the guardian reads it.
ACTIVE_FILE="$STATE_DIR/restore-test-active.txt"
MARKED=0

log() { printf '[%s] %s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$*"; }
die() { log "ERROR: $*"; FAIL_REASON="$*"; exit 1; }
FAIL_REASON=""

# Extra arguments go to psql: values reach the SQL as psql variables (-v name=value, used as :'name'), which psql
# quotes, so no setting is pasted into a statement.
live_sql() {
  docker exec -i "$LIVE_CONTAINER" sh -c 'psql -U "${POSTGRES_USER:-agent_memory}" -d "${POSTGRES_DB:-agent_memory}" -At -F "|" -v ON_ERROR_STOP=1 -q "$@"' psql "$@" |
    tr -d '\r'
}
test_sql() {
  docker exec -i "$NAME" psql -U postgres -d agent_memory -At -F "|" -v ON_ERROR_STOP=1 -q "$@" | tr -d '\r'
}
quote_table() { printf '%s' "$1" | awk -F. '{ printf "\"%s\".\"%s\"", $1, $2 }'; }
check_settings() {
  local t
  for t in $KEYED_TABLES "$PURGE_LINKS_TABLE" "$PURGE_RECEIPTS_TABLE"; do
    [[ "$t" =~ ^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$ ]] || die "not a schema.table name: $t"
  done
  [[ "$IN_FLIGHT_SECONDS" =~ ^[0-9]+$ ]] || die "IN_FLIGHT_SECONDS is not a whole number of seconds: $IN_FLIGHT_SECONDS"
  if [[ -n "$SPLIT_TABLE" ]]; then
    [[ "$SPLIT_TABLE" =~ ^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$ ]] || die "not a schema.table name: $SPLIT_TABLE"
    for t in $SPLIT_FINGERPRINT_COLUMNS $SPLIT_PAYLOAD_SHA_COLUMNS; do
      [[ "$t" =~ ^[a-z_][a-z0-9_]*$ ]] || die "not a column name: $t"
    done
    [[ -n "$SPLIT_FINGERPRINT_COLUMNS" ]] || die "SPLIT_TABLE needs SPLIT_FINGERPRINT_COLUMNS"
    [[ -z "$SPLIT_PAYLOAD_SHA_COLUMNS" || "$(wc -w <<< "$SPLIT_PAYLOAD_SHA_COLUMNS")" -eq 2 ]] ||
      die "SPLIT_PAYLOAD_SHA_COLUMNS is two columns: the value and its hex SHA-256"
  fi
  for t in SERVING_ANEW_MAX SERVING_BASELINE_SECONDS WATCH_INTERVAL_SECONDS TEST_LIMIT_SECONDS TEST_LIMIT_RESERVE_SECONDS RESTORE_TIMEOUT_SECONDS; do
    [[ "${!t}" =~ ^[0-9]+$ ]] || die "$t is not a whole number: ${!t}"
  done
  [[ -z "$SERVING_LOG_DB" || "$SERVING_LOG_DB" =~ ^[a-z_][a-z0-9_]*$ ]] || die "not a database name: $SERVING_LOG_DB"
}
available_kb_of() { df -Pk "$1" | awk 'NR > 1 { v = $4 } END { print v }'; }

# The part's fingerprint, the same query as backup_agent_memory_pg.sh 3.5.0's split_fingerprint_sql; keep them identical.
split_fingerprint_sql() {
  local cols="" order="" c
  for c in $SPLIT_FINGERPRINT_COLUMNS; do
    cols+="${cols:+, }\"$c\"::text"; order+="${order:+, }\"$c\""
  done
  printf "select count(*) || '|' || md5(coalesce(string_agg(concat_ws(':', %s), ',' order by %s), '')) from %s;" \
    "$cols" "$order" "$(quote_table "$SPLIT_TABLE")"
}

# serving_rates <since epoch> <until epoch>: tok/s of the service's answers that count, finished in [since, until),
# one per line. Errors print nothing, so an unreadable log never stops or pauses the test.
serving_rates() {
  local since="$1" until="$2"
  if [[ -n "$SERVING_LOG_DB" ]]; then
    # The request log, read by its (service, received_at) index (no Strata request lasts an hour); whether an answer
    # ran alone is decided here on those few rows, not by a join in the database.
    docker exec -i -e SDB="$SERVING_LOG_DB" "$LIVE_CONTAINER" sh -c \
      'psql -U "${POSTGRES_USER:-agent_memory}" -d "$SDB" -At -F "|" -v ON_ERROR_STOP=1 -q "$@"' psql \
      -v svc="$SERVING_LOG_SERVICE" -v since="$(( since - 3600 ))" -v until="$until" 2>/dev/null <<'SQL' |
begin transaction read only;
set local statement_timeout = '20s';
select extract(epoch from first_token_at)::bigint, extract(epoch from finished_at)::bigint,
       coalesce((timings->>'predicted_n')::numeric, completion_tokens, 0),
       case when (timings->>'predicted_ms')::numeric > 0
            then round((timings->>'predicted_n')::numeric * 1000 / (timings->>'predicted_ms')::numeric, 2)
            when finished_at > first_token_at
            then round(completion_tokens / extract(epoch from finished_at - first_token_at)::numeric, 2) end,
       coalesce((timings->>'prompt_n')::numeric, -1)
  from request_log
 where service = :'svc' and outcome = 'ok' and first_token_at is not null and finished_at is not null
   and received_at >= to_timestamp(:since) and received_at < to_timestamp(:until);
commit;
SQL
      tr -d '\r' | awk -F'|' -v since="$since" -v until="$until" -v cut="$SERVING_ANEW_MAX" '
        NF >= 5 { n++; s[n] = $1; e[n] = $2; tok[n] = $3; rate[n] = $4; anew[n] = $5 }
        END {
          for (i = 1; i <= n; i++) {
            if (e[i] < since || e[i] >= until || tok[i] < 100 || rate[i] == "" || anew[i] < 0 || anew[i] >= cut) continue
            alone = 1
            for (j = 1; j <= n; j++) if (j != i && s[j] < e[i] && e[j] > s[i]) { alone = 0; break }
            if (alone) print rate[i]
          }
        }' || true
    return 0
  fi
  # Without the request log: the journal's "done" lines of SERVING_UNIT, every answer of 100+ tokens.
  [[ -n "$SERVING_UNIT" ]] || return 0
  journalctl -u "$SERVING_UNIT" --since "@$since" --until "@$until" --no-pager -o cat 2>/dev/null |
    grep -oE 'done: [0-9]+ tokens in [0-9]+ s \([0-9.]+ tok/s\)' |
    awk '{ n = $2; r = $7; gsub(/\(/, "", r); if (n >= 100) print r }' || true
}

# The median ((n+1)/2-th smallest) of stdin, and how many values: "<median> <n>" ("- 0" when empty)
median_of() { sort -n | awk '{ a[NR] = $1 } END { if (NR) print a[int((NR + 1) / 2)] " " NR; else print "- 0" }'; }

# Pause and thaw the restore container (all of its processes, pg_restore and the Postgres backend it drives).
pause_restore() { docker pause "$NAME" >/dev/null 2>&1 && CONTAINER_PAUSED=1; }
resume_restore() { [[ "$CONTAINER_PAUSED" == "1" ]] || return 0; docker unpause "$NAME" >/dev/null 2>&1 && CONTAINER_PAUSED=0; }

space_math() {
  LATEST_ID="$(tr -d '\r\n' < "$DEST_ROOT/latest_backup_id.txt")"
  [[ "$LATEST_ID" =~ ^agent_memory_[0-9]{8}T[0-9]{6}Z$ ]] || die "no valid backup pointer in $DEST_ROOT"
  DUMP="$DEST_ROOT/dumps/$LATEST_ID.dump"
  MANIFEST="$DEST_ROOT/manifests/$LATEST_ID.manifest.json"
  DUMP_BYTES="$(stat -c %s "$DUMP")"
  LIVE_DB_BYTES="$(echo "select pg_database_size(current_database());" | live_sql)"
  IMAGE_GIB=$(( (LIVE_DB_BYTES + 1073741823) / 1073741824 + IMAGE_EXTRA_GIB ))
  IMAGE_KB=$(( IMAGE_GIB * 1048576 ))
  # 1.2.0: the part this backup pairs with. The next nightly dumps a new part only when the live table's fingerprint
  # has changed since this part, so only then does its need count here.
  local split=() live_fp=""
  mapfile -t split < <(python3 -c 'import json,sys; m=json.load(open(sys.argv[1])); m.get("split_part_id") and print(m["split_part_id"])' "$MANIFEST" 2>/dev/null)
  if [[ "${#split[@]}" -ge 1 ]]; then
    [[ "${split[0]}" =~ ^agent_memory_[0-9]{8}T[0-9]{6}Z$ ]] || die "the manifest names an invalid part: ${split[0]}"
    PART_ID="${split[0]}"
    PART_DUMP="$DEST_ROOT/parts/$PART_ID.dump"
    PART_MANIFEST="$DEST_ROOT/parts/$PART_ID.manifest.json"
    PART_BYTES="$(stat -c %s "$PART_DUMP" 2>/dev/null || echo 0)"
    PART_FP="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["fingerprint"])' "$PART_MANIFEST" 2>/dev/null || true)"
    PART_ROWS="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["rows"])' "$PART_MANIFEST" 2>/dev/null || true)"
    if [[ -n "$SPLIT_TABLE" && -n "$SPLIT_FINGERPRINT_COLUMNS" ]]; then
      live_fp="$(split_fingerprint_sql | live_sql 2>/dev/null || true)"
    fi
    if [[ -n "$live_fp" && "$live_fp" == "$PART_FP" ]]; then
      PART_CHANGED=no
    else
      PART_CHANGED=yes
      PART_NEED_KB=$(( PART_BYTES / 1024 * (100 + SIZE_HEADROOM_PERCENT) / 100 ))
    fi
  fi
  NIGHTLY_NEED_KB=$(( DUMP_BYTES / 1024 * (100 + SIZE_HEADROOM_PERCENT) / 100 + PART_NEED_KB + LOCAL_MIN_FREE_KB ))
  STAGING_FREE_KB="$(available_kb_of "$STAGING_DRIVE")"
  [[ -e "$IMAGE_FILE" ]] && STAGING_FREE_KB=$(( STAGING_FREE_KB + $(stat -c %s "$IMAGE_FILE") / 1024 ))
  AFTER_KB=$(( STAGING_FREE_KB - IMAGE_KB ))
  # 1.3.0: one after the other (see the header): room for the image plus the floor during the test, and for the
  # nightly's need after the image is gone.
  DURING_NEED_KB=$(( IMAGE_KB + LOCAL_MIN_FREE_KB ))
  SPACE_NEED_KB=$(( DURING_NEED_KB > NIGHTLY_NEED_KB ? DURING_NEED_KB : NIGHTLY_NEED_KB ))
  log "space: staging_free=$((STAGING_FREE_KB / 1048576)) GiB image=$IMAGE_GIB GiB (live db $((LIVE_DB_BYTES / 1073741824)) GiB + $IMAGE_EXTRA_GIB) after=$((AFTER_KB / 1048576)) GiB nightly_need=$((NIGHTLY_NEED_KB / 1048576)) GiB (dump $((DUMP_BYTES / 1073741824)) GiB + ${SIZE_HEADROOM_PERCENT}% + floor $((LOCAL_MIN_FREE_KB / 1048576)) GiB)"
  log "space: needs $((SPACE_NEED_KB / 1048576)) GiB free: the larger of image + floor ($((DURING_NEED_KB / 1048576)) GiB, during the test) and the next nightly's need ($((NIGHTLY_NEED_KB / 1048576)) GiB, after the image is deleted); $([[ "$STAGING_FREE_KB" -ge "$SPACE_NEED_KB" ]] && echo "it has $(( (STAGING_FREE_KB - SPACE_NEED_KB) / 1048576 )) GiB to spare" || echo "it is $(( (SPACE_NEED_KB - STAGING_FREE_KB) / 1048576 )) GiB short")"
  [[ -z "$PART_ID" ]] ||
    log "space: part $PART_ID $((PART_BYTES / 1073741824)) GiB; live ${SPLIT_TABLE:-table} fingerprint ${live_fp:-unread} vs the part's ${PART_FP:-none}: $([[ "$PART_CHANGED" == "no" ]] && echo "unchanged, so the next nightly reuses the part" || echo "changed, so the next nightly dumps a new part (counted: $((PART_NEED_KB / 1048576)) GiB)")"
}

write_result() {
  local status="$1" detail="$2"
  local finished; finished="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  mkdir -p "$STATE_DIR/restore-tests"
  python3 - "$STATE_DIR/restore-tests/$STAMP.json" "$status" "$detail" "$finished" "${COUNTS_FILE:-}" <<PY
import json, os, sys
path, status, detail, finished, counts_file = sys.argv[1:6]
counts = json.load(open(counts_file)) if counts_file and os.path.exists(counts_file) else {}
out = {"status": status, "detail": detail, "backup_id": "${LATEST_ID:-}", "dump_bytes": int("${DUMP_BYTES:-0}" or 0),
       "dump_sha256_verified": "${SHA_OK:-no}" == "yes", "started_at_utc": "$STARTED_UTC", "finished_at_utc": finished,
       "image_gib": int("${IMAGE_GIB:-0}" or 0), "restored_db_bytes": int("${RESTORED_DB_BYTES:-0}" or 0),
       "pg_restore_seconds": int("${RESTORE_SECONDS:-0}" or 0), "serving_median_tok_s": "${SERVING_MEDIAN:-}",
       "pg_restore_paused_seconds": int("${RESTORE_PAUSED_SECONDS:-0}" or 0), "pg_restore_pauses": int("${RESTORE_PAUSES:-0}" or 0),
       "part_id": "${PART_ID:-}" or None, "part_bytes": int("${PART_BYTES:-0}" or 0), "part_changed_since": "${PART_CHANGED:-}" or None,
       "script": "restore_test_agent_memory.sh $VERSION", "host": os.uname().nodename, **counts}
tmp = path + ".tmp"
with open(tmp, "w") as f: json.dump(out, f, indent=2); f.write("\n")
os.replace(tmp, path)
PY
  cp -f "$STATE_DIR/restore-tests/$STAMP.json" "$STATE_DIR/restore-test-latest.json.tmp"
  mv -f "$STATE_DIR/restore-test-latest.json.tmp" "$STATE_DIR/restore-test-latest.json"
  mkdir -p "$DEST_ROOT/restore-tests" 2>/dev/null &&
    cp -f "$STATE_DIR/restore-tests/$STAMP.json" "$DEST_ROOT/restore-tests/$STAMP.json" 2>/dev/null &&
    cp -f "$STATE_DIR/restore-tests/$STAMP.json" "$DEST_ROOT/restore-tests/latest-restore.json" 2>/dev/null || true
  log "result: $status ($detail) -> $STATE_DIR/restore-test-latest.json"
}

cleanup() {
  local rc=$?
  set +e
  trap '' HUP INT TERM
  # 1.2.0: a frozen container is thawed first, so its removal never waits on it.
  [[ "$CONTAINER_PAUSED" == "1" ]] && resume_restore && log "thawed container $NAME"
  [[ "$CONTAINER_STARTED" == "1" ]] && docker rm -f "$NAME" >/dev/null 2>&1 && log "removed container $NAME"
  if [[ "$MOUNTED" == "1" ]]; then
    for _ in 1 2 3 4 5; do sudo -n umount "$MOUNT_DIR" 2>/dev/null && break; sleep 3; done
    mountpoint -q "$MOUNT_DIR" && log "WARN: $MOUNT_DIR is still mounted" || log "unmounted $MOUNT_DIR"
  fi
  [[ -n "$LOOP_DEV" ]] && sudo -n losetup -d "$LOOP_DEV" 2>/dev/null && log "detached $LOOP_DEV"
  if [[ "$IMAGE_CREATED" == "1" && -e "$IMAGE_FILE" ]]; then
    rm -f -- "$IMAGE_FILE" && log "deleted image $IMAGE_FILE" || log "WARN: could not delete $IMAGE_FILE"
  fi
  [[ -n "$WORK_TMP" ]] && rm -rf -- "$WORK_TMP"
  # 1.3.0: the marker goes last, so a run stopped inside this cleanup still leaves it for the guardian.
  [[ "$MARKED" == "1" ]] && rm -f -- "$ACTIVE_FILE"
  if [[ "$rc" -ne 0 && "$rc" -ne 2 && "$rc" -ne 75 && "${RESULT_WRITTEN:-0}" != "1" ]]; then
    write_result fail "${FAIL_REASON:-exit $rc}"
  fi
  exit "$rc"
}

# 1.3.0: what a run that never finished its cleanup left (from its marker: name, image, mount point): its container,
# the mount, every loop device on the image, the image.
remove_run_leftovers() {
  local name="$1" image="$2" mount="$3" dev
  if docker inspect "$name" >/dev/null 2>&1; then
    docker unpause "$name" >/dev/null 2>&1 || true
    docker rm -f "$name" >/dev/null 2>&1 && log "${4}removed container $name"
  fi
  if [[ -n "$mount" ]] && mountpoint -q "$mount"; then
    for _ in 1 2 3 4 5; do sudo -n umount "$mount" 2>/dev/null && break; sleep 3; done
    mountpoint -q "$mount" && log "${4}WARN: $mount is still mounted" || log "${4}unmounted $mount"
  fi
  if [[ -n "$image" ]]; then
    for dev in $(losetup -j "$image" 2>/dev/null | cut -d: -f1); do
      sudo -n losetup -d "$dev" 2>/dev/null && log "${4}detached $dev"
    done
    [[ -e "$image" ]] && { rm -f -- "$image" && log "${4}deleted image $image" || log "${4}WARN: could not delete $image"; }
  fi
}

# 1.3.0: the guardian, started with setsid so the cron's timeout does not signal it. It waits for the run (pid) to
# end, however it ends; a marker still naming that run means its cleanup never ran, so it removes what the run left.
guard_main() {
  local pid="$1" name="$2" act=()
  tail --pid="$pid" -f /dev/null 2>/dev/null || true
  [[ -s "$ACTIVE_FILE" ]] || exit 0
  mapfile -t act < "$ACTIVE_FILE"
  [[ "${act[0]:-}" == "$name" ]] || exit 0
  log "guard: the restore test $name ended without its cleanup; removing what it left"
  remove_run_leftovers "${act[0]}" "${act[1]:-}" "${act[2]:-}" "guard: "
  rm -f -- "$ACTIVE_FILE"
  # The run wrote no result; record that it did not finish, so the backup check reports it.
  STARTED_UTC=""
  write_result fail "the run $name was killed before it finished; its guardian removed the container, mount and image it left"
  log "guard: done"
}

run_locked() {
  STARTED_UTC="$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  trap cleanup EXIT
  trap 'FAIL_REASON="stopped by signal"; exit 143' HUP INT TERM
  log "restore test $VERSION start ($NAME)"
  docker inspect "$LIVE_CONTAINER" >/dev/null || die "live container missing: $LIVE_CONTAINER"
  local image_id pg_uid
  image_id="$(docker inspect -f '{{.Image}}' "$LIVE_CONTAINER")"
  pg_uid="$(docker exec "$LIVE_CONTAINER" id -u postgres)"
  ls "$DEST_ROOT" >/dev/null 2>&1 || die "destination not readable: $DEST_ROOT"
  check_settings
  # 1.3.0: a marker left by an earlier run means that run (and its guardian) never cleaned up, for example after a
  # machine crash; this run holds the lock, so no other test owns those things. Remove them before the space math.
  if [[ -s "$ACTIVE_FILE" ]]; then
    local old=()
    mapfile -t old < "$ACTIVE_FILE"
    log "an earlier run ($(head -n 1 "$ACTIVE_FILE")) left its marker; removing what it left"
    remove_run_leftovers "${old[0]:-}" "${old[1]:-}" "${old[2]:-}" ""
    rm -f -- "$ACTIVE_FILE"
  fi
  space_math
  (( STAGING_FREE_KB >= SPACE_NEED_KB )) || die "the staging drive $STAGING_DRIVE has $((STAGING_FREE_KB / 1048576)) GiB free; the test needs $((SPACE_NEED_KB / 1048576)) GiB (image + floor $((DURING_NEED_KB / 1048576)) GiB now, the nightly's $((NIGHTLY_NEED_KB / 1048576)) GiB after); not starting"
  [[ ! -e "$IMAGE_FILE" ]] || die "an earlier image is still present: $IMAGE_FILE (delete it after checking no test runs)"
  mountpoint -q "$MOUNT_DIR" && die "$MOUNT_DIR is already mounted"

  local manifest_size manifest_sha id_ts
  manifest_size="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["size_bytes"])' "$MANIFEST")"
  manifest_sha="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["sha256"])' "$MANIFEST")"
  # When the backup started (its id, taken before the manifest counts) and when pg_dump started (the manifest, taken
  # after them); an older manifest without started_at_utc gets no in-flight allowance.
  id_ts="${LATEST_ID#agent_memory_}"
  BACKUP_STARTED="${id_ts:0:4}-${id_ts:4:2}-${id_ts:6:2}T${id_ts:9:2}:${id_ts:11:2}:${id_ts:13:2}Z"
  DUMP_STARTED="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("started_at_utc") or "")' "$MANIFEST")"
  [[ "$DUMP_STARTED" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] || DUMP_STARTED=""
  [[ "$DUMP_BYTES" == "$manifest_size" ]] || die "dump size $DUMP_BYTES differs from the manifest $manifest_size"
  log "hashing $DUMP"
  [[ "$(sha256sum "$DUMP" | awk '{print $1}')" == "$manifest_sha" ]] || die "dump sha256 differs from the manifest"
  SHA_OK=yes
  log "dump sha256 matches the manifest"
  if [[ -n "$PART_ID" ]]; then
    # 1.2.0: the part the backup pairs with, against its own manifest.
    local part_size part_sha
    part_size="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["size_bytes"])' "$PART_MANIFEST" 2>/dev/null || true)"
    part_sha="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["sha256"])' "$PART_MANIFEST" 2>/dev/null || true)"
    [[ -n "$part_size" && "$PART_BYTES" == "$part_size" ]] || die "part $PART_ID: size $PART_BYTES differs from its manifest ${part_size:-unreadable}"
    log "hashing the part $PART_DUMP"
    [[ "$(sha256sum "$PART_DUMP" | awk '{print $1}')" == "$part_sha" ]] || die "part $PART_ID: sha256 differs from its manifest"
    log "part sha256 matches its manifest ($PART_ROWS rows, fingerprint $PART_FP)"
  fi

  # 1.2.0: the watch's reference speed, from the answers that count in the SERVING_BASELINE_SECONDS before this test
  # (at least 20), else the last 24 hours, else 85 tok/s.
  local threshold="" watch_on=0 now0 base_line
  if [[ -n "$SERVING_LOG_DB" || -n "$SERVING_UNIT" ]]; then
    watch_on=1
    now0=$(date +%s)
    base_line="$(serving_rates $(( now0 - SERVING_BASELINE_SECONDS )) "$now0" | median_of)"
    if (( ${base_line#* } >= 20 )); then
      SERVING_MEDIAN="${base_line% *}"
    else
      base_line="$(serving_rates $(( now0 - 86400 )) "$now0" | median_of)"
      (( ${base_line#* } >= 20 )) && SERVING_MEDIAN="${base_line% *}" || SERVING_MEDIAN=85
    fi
    threshold="$(awk -v m="$SERVING_MEDIAN" -v f="$WATCH_FRACTION" 'BEGIN { printf "%.1f", m * f }')"
    local source_text
    if [[ -n "$SERVING_LOG_DB" ]]; then
      source_text="the request log in $SERVING_LOG_DB ($SERVING_LOG_SERVICE answers of 100+ tokens that ran alone and read under $SERVING_ANEW_MAX tokens anew)"
    else
      source_text="the journal of $SERVING_UNIT (answers of 100+ tokens)"
    fi
    log "serving watch on $source_text: reference median ${SERVING_MEDIAN} tok/s (${base_line#* } answers); while the last 20 minutes hold at least 4 such answers with a median under $threshold tok/s the restore is paused, and it resumes when that clears"
  else
    log "serving watch off (neither SERVING_LOG_DB nor SERVING_UNIT is set)"
  fi

  WORK_TMP="$(mktemp -d /tmp/agent-memory-restore-test.XXXXXX)"
  # 1.3.0: the marker and the guardian come before anything that needs cleaning up exists.
  printf '%s\n%s\n%s\n%s\n' "$NAME" "$IMAGE_FILE" "$MOUNT_DIR" "$$" > "$ACTIVE_FILE.tmp" && mv -f "$ACTIVE_FILE.tmp" "$ACTIVE_FILE"
  MARKED=1
  setsid "$(readlink -f "$0")" guard "$$" "$NAME" < /dev/null &
  log "guardian started (pid $!) for $NAME"
  truncate -s "${IMAGE_GIB}G" "$IMAGE_FILE"; IMAGE_CREATED=1
  mkfs.ext4 -F -q -m 0 -T largefile -J size=256 -E lazy_itable_init=1,lazy_journal_init=1 -L amrestoretest "$IMAGE_FILE"
  LOOP_DEV="$(sudo -n losetup --direct-io=on --find --show "$IMAGE_FILE")"
  sudo -n mkdir -p "$MOUNT_DIR"
  sudo -n mount -o noatime "$LOOP_DEV" "$MOUNT_DIR"; MOUNTED=1
  sudo -n install -d -o "$pg_uid" -g "$pg_uid" -m 700 "$MOUNT_DIR/pgdata"
  log "image $IMAGE_FILE (${IMAGE_GIB} GiB ext4 on $LOOP_DEV, direct I/O) mounted at $MOUNT_DIR"

  docker run -d --name "$NAME" --label agent-memory.restore-test=1 --network none --cpus "$CPUS" --cpu-shares 128 \
    --memory "$MEMORY" --memory-swap "$MEMORY" --shm-size 1g \
    -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=agent_memory \
    -v "$MOUNT_DIR/pgdata:/var/lib/postgresql/data" -v "$DUMP:/backup.dump:ro" ${PART_ID:+-v "$PART_DUMP:/part.dump:ro"} "$image_id" \
    postgres -c listen_addresses= -c fsync=off -c synchronous_commit=off -c full_page_writes=off \
    -c wal_level=minimal -c max_wal_senders=0 -c max_wal_size=4GB -c shared_buffers=1GB \
    -c maintenance_work_mem=3GB -c max_parallel_maintenance_workers=0 -c autovacuum=off >/dev/null
  CONTAINER_STARTED=1
  # The image's entrypoint runs initdb and a temporary server, then restarts; wait for the final server.
  local ready=0
  for _ in $(seq 1 150); do
    if docker logs "$NAME" 2>&1 | grep -q 'PostgreSQL init process complete' &&
       [[ "$(echo 'select 1;' | test_sql 2>/dev/null)" == "1" ]]; then ready=1; break; fi
    sleep 2
  done
  [[ "$ready" == "1" ]] || die "the throwaway Postgres did not start"

  log "pg_restore -j 2 of $LATEST_ID into $NAME${PART_ID:+, then pg_restore --data-only of part $PART_ID}"
  local t0 restore_pid rc=0 window_start now last ran=0 paused_s=0 pauses=0 check deadline
  t0=$(date +%s); last=$t0
  # The restore phase ends TEST_LIMIT_RESERVE_SECONDS before the cron's limit, so a long pause ends with a result.
  deadline=$(( $(date -d "$STARTED_UTC" +%s) + TEST_LIMIT_SECONDS - TEST_LIMIT_RESERVE_SECONDS ))
  (
    docker exec "$NAME" pg_restore -U postgres -d agent_memory --no-owner --no-acl --exit-on-error -j 2 /backup.dump || exit $?
    if [[ -n "$PART_ID" ]]; then
      log "main dump restored; pg_restore --data-only of part $PART_ID" >&2
      docker exec "$NAME" pg_restore -U postgres -d agent_memory --data-only --no-owner --no-acl --exit-on-error /part.dump || exit $?
    fi
  ) > "$WORK_TMP/pg_restore.out" 2>&1 &
  restore_pid=$!
  while kill -0 "$restore_pid" 2>/dev/null; do
    sleep "$WATCH_INTERVAL_SECONDS"
    now=$(date +%s)
    if [[ "$CONTAINER_PAUSED" == "1" ]]; then paused_s=$(( paused_s + now - last )); else ran=$(( ran + now - last )); fi
    last=$now
    kill -0 "$restore_pid" 2>/dev/null || break
    if (( ran > RESTORE_TIMEOUT_SECONDS )); then
      resume_restore; kill "$restore_pid" 2>/dev/null
      die "pg_restore ran over ${RESTORE_TIMEOUT_SECONDS}s (paused ${paused_s}s besides)"
    fi
    if (( now >= deadline )); then
      if [[ "$CONTAINER_PAUSED" == "1" ]]; then resume_restore && log "thawed $NAME to stop the restore"; fi
      kill "$restore_pid" 2>/dev/null || true
      log "the restore phase reached its limit ($((TEST_LIMIT_SECONDS - TEST_LIMIT_RESERVE_SECONDS))s after the start): pg_restore ran ${ran}s and was paused ${paused_s}s in $pauses pause(s) for the serving watch; stopping the test"
      RESULT_WRITTEN=1
      write_result aborted "the restore did not finish before the test's limit: pg_restore ran ${ran}s and was paused ${paused_s}s in $pauses pause(s) while the served model was slow"
      exit 2
    fi
    [[ "$watch_on" == "1" ]] || continue
    # Window: the last 20 minutes, never earlier than the restore's start.
    window_start=$(( now - 1200 )); (( window_start < t0 )) && window_start=$t0
    check="$(serving_rates "$window_start" "$now" | median_of)"
    if (( ${check#* } >= 4 )) && awk -v m="${check% *}" -v t="$threshold" 'BEGIN { exit !(m < t) }'; then
      if [[ "$CONTAINER_PAUSED" != "1" ]]; then
        if pause_restore; then
          pauses=$(( pauses + 1 ))
          log "serving slowed: median ${check% *} tok/s over ${check#* } answers in 20 min, under $threshold; paused the restore (pause $pauses, docker pause $NAME)"
        else
          log "WARN: serving slowed (median ${check% *} over ${check#* }), and docker pause failed; the restore goes on"
        fi
      fi
    elif [[ "$CONTAINER_PAUSED" == "1" ]]; then
      if resume_restore; then
        log "serving check cleared (median ${check% *} over ${check#* } answers in 20 min, threshold $threshold); resumed the restore after ${paused_s}s paused in all"
      else
        log "WARN: docker unpause failed; trying again at the next check"
      fi
    fi
  done
  resume_restore
  wait "$restore_pid" || rc=$?
  RESTORE_SECONDS=$(( $(date +%s) - t0 ))
  if [[ "$rc" -ne 0 ]]; then
    tail -n 20 "$WORK_TMP/pg_restore.out" | sed 's/^/  pg_restore: /'
    die "pg_restore exited $rc after ${RESTORE_SECONDS}s"
  fi
  RESTORE_PAUSED_SECONDS=$paused_s; RESTORE_PAUSES=$pauses
  log "pg_restore finished in ${RESTORE_SECONDS}s (paused ${paused_s}s in $pauses pause(s))"

  # 1.2.0: the restored part against its manifest: rows and fingerprint, and every value's SHA-256.
  : > "$WORK_TMP/part_problems.txt"; : > "$WORK_TMP/part_notes.txt"
  if [[ -n "$PART_ID" && -n "$SPLIT_TABLE" ]]; then
    local fp_restored bad_sha=""
    fp_restored="$(split_fingerprint_sql | test_sql)"
    if [[ "$fp_restored" == "$PART_FP" ]]; then
      echo "part $PART_ID restored into $SPLIT_TABLE: ${fp_restored%%|*} rows, fingerprint equal to its manifest" >> "$WORK_TMP/part_notes.txt"
    else
      echo "part $PART_ID: the restored $SPLIT_TABLE has fingerprint $fp_restored, its manifest $PART_FP" >> "$WORK_TMP/part_problems.txt"
    fi
    if [[ -n "$SPLIT_PAYLOAD_SHA_COLUMNS" ]]; then
      local value_col sha_col
      read -r value_col sha_col <<< "$SPLIT_PAYLOAD_SHA_COLUMNS"
      bad_sha="$(echo "select count(*) filter (where encode(sha256(\"$value_col\"), 'hex') is distinct from \"$sha_col\"), count(*) from $(quote_table "$SPLIT_TABLE");" | test_sql)"
      if [[ "${bad_sha%%|*}" == "0" ]]; then
        echo "part $PART_ID: every one of ${bad_sha#*|} values matches its stored SHA-256" >> "$WORK_TMP/part_notes.txt"
      else
        echo "part $PART_ID: ${bad_sha%%|*} of ${bad_sha#*|} restored values differ from their stored SHA-256" >> "$WORK_TMP/part_problems.txt"
      fi
    fi
  elif [[ -n "$PART_ID" ]]; then
    echo "part $PART_ID restored; SPLIT_TABLE is not set here, so it was not checked against its manifest" >> "$WORK_TMP/part_notes.txt"
  fi

  RESTORED_DB_BYTES="$(echo 'select pg_database_size(current_database());' | test_sql)"
  # Exact count of every restored table, bounded by a key so rows written to live after the dump do not count:
  # a single-column integer primary key (any name) or an integer id, else an insert-time column (created_at,
  # occurred_at, inserted_at), at the restored maximum; else the whole table. (1.0.1 bounded only by a column named
  # id, so agent_coordination.events and messages were compared whole and failed on rows added after the dump.)
  echo "select n.nspname||'.'||c.relname,
               coalesce(
                 (select a.attname from pg_index i join pg_attribute a on a.attrelid = i.indrelid and a.attnum = i.indkey[0]
                   where i.indrelid = c.oid and i.indisprimary and i.indnatts = 1
                     and a.atttypid in ('int2'::regtype, 'int4'::regtype, 'int8'::regtype)),
                 (select a.attname from pg_attribute a where a.attrelid = c.oid and a.attname = 'id' and not a.attisdropped
                     and a.atttypid in ('int2'::regtype, 'int4'::regtype, 'int8'::regtype))),
               (select a.attname from pg_attribute a where a.attrelid = c.oid and not a.attisdropped
                   and a.attname in ('created_at', 'occurred_at', 'inserted_at')
                   and a.atttypid in ('timestamptz'::regtype, 'timestamp'::regtype)
                 order by array_position(array['created_at', 'occurred_at', 'inserted_at'], a.attname::text) limit 1)
        from pg_class c join pg_namespace n on n.oid = c.relnamespace
        where c.relkind in ('r','p') and n.nspname not in ('pg_catalog','information_schema','pg_toast') order by 1;" |
    test_sql > "$WORK_TMP/tables.txt"
  : > "$WORK_TMP/restored.txt"   # table|rows|key|kind|max
  while IFS='|' read -r table int_key ts_key; do
    [[ -n "$table" ]] || continue
    local q; q="$(printf '%s' "$table" | awk -F. '{ printf "\"%s\".\"%s\"", $1, $2 }')"
    if [[ -n "$int_key" ]]; then
      echo "select count(*), '$int_key', 'int', coalesce(max(\"$int_key\"), 0) from $q;" | test_sql | sed "s#^#$table|#" >> "$WORK_TMP/restored.txt"
    elif [[ -n "$ts_key" ]]; then
      echo "select count(*), '$ts_key', 'ts', coalesce(max(\"$ts_key\")::text, '') from $q;" | test_sql | sed "s#^#$table|#" >> "$WORK_TMP/restored.txt"
    else
      echo "select count(*), '', 'none', '' from $q;" | test_sql | sed "s#^#$table|#" >> "$WORK_TMP/restored.txt"
    fi
  done < "$WORK_TMP/tables.txt"
  # 1.1.0: each keyed table's ids in the restore, the rows the capture adapter owned there (its events, and the archives
  # of those events, as its purge deletes them), and the purges its receipts in the dump record since the backup started.
  : > "$WORK_TMP/keyed.txt"   # n|table|key|max|insert-time column of each keyed table restored with an integer key
  local n=0 kt t_line kkey kkind kmax kts
  for kt in $KEYED_TABLES; do
    t_line="$(awk -F'|' -v t="$kt" '$1 == t { print; exit }' "$WORK_TMP/restored.txt")"
    IFS='|' read -r _ _ kkey kkind kmax <<< "$t_line"
    [[ "$kkind" == "int" ]] || continue
    kts="$(awk -F'|' -v t="$kt" '$1 == t { print $3; exit }' "$WORK_TMP/tables.txt")"
    n=$((n + 1))
    printf '%s|%s|%s|%s|%s\n' "$n" "$kt" "$kkey" "$kmax" "$kts" >> "$WORK_TMP/keyed.txt"
    echo "copy (select \"$kkey\" from $(quote_table "$kt") order by 1) to stdout;" | test_sql > "$WORK_TMP/restored.ids.$n"
  done
  : > "$WORK_TMP/owned.txt"   # E|event id|event id, or A|archive id|its event id
  if awk -F'|' -v t="$PURGE_LINKS_TABLE" '$1 == t { f = 1 } END { exit !f }' "$WORK_TMP/restored.txt"; then
    test_sql -v purge_type="$PURGE_EVENT_TYPE" -v purge_source="$PURGE_SOURCE" > "$WORK_TMP/owned.txt" <<SQL
copy (select 'E', e.id, e.id from public.agent_memory_events e
       where e.event_type = :'purge_type' and e.source = :'purge_source'
         and exists (select 1 from $(quote_table "$PURGE_LINKS_TABLE") l where l.event_id = e.id)
      union all
      select 'A', a.id, a.event_id from public.agent_memory_payload_archives a
        join public.agent_memory_events e on e.id = a.event_id
       where e.event_type = :'purge_type' and e.source = :'purge_source'
         and exists (select 1 from $(quote_table "$PURGE_LINKS_TABLE") l where l.event_id = e.id)) to stdout with (delimiter '|');
SQL
  fi
  echo "0|0" > "$WORK_TMP/purged.txt"   # events|archives
  if awk -F'|' -v t="$PURGE_RECEIPTS_TABLE" '$1 == t { f = 1 } END { exit !f }' "$WORK_TMP/restored.txt"; then
    test_sql -v since="$BACKUP_STARTED" > "$WORK_TMP/purged.txt" <<SQL
select coalesce(sum(case when jsonb_typeof(receipt->'purged'->'events') = 'number' then (receipt->'purged'->>'events')::bigint end), 0),
       coalesce(sum(case when jsonb_typeof(receipt->'purged'->'archives') = 'number' then (receipt->'purged'->>'archives')::bigint end), 0)
  from $(quote_table "$PURGE_RECEIPTS_TABLE") where created_at >= :'since'::timestamptz;
SQL
  fi

  # The same counts on the live DB in one read-only snapshot, with the same bounds. A table dropped from live since the
  # dump is skipped (reported with live_rows null). 1.1.0: in the same snapshot, each keyed table's ids up to the
  # restored maximum, those of them live created within IN_FLIGHT_SECONDS before the dump started, and the event ids
  # the capture adapter's links still name. Lines that start with @ go to their own files.
  echo "select n.nspname||'.'||c.relname from pg_class c join pg_namespace n on n.oid=c.relnamespace
        where c.relkind in ('r','p') and n.nspname not in ('pg_catalog','information_schema','pg_toast');" |
    live_sql > "$WORK_TMP/live_tables.txt"
  {
    echo "begin transaction isolation level repeatable read read only;"
    while IFS='|' read -r table count key kind maxval; do
      grep -qxF "$table" "$WORK_TMP/live_tables.txt" || continue
      local q; q="$(printf '%s' "$table" | awk -F. '{ printf "\"%s\".\"%s\"", $1, $2 }')"
      if [[ "$kind" == "int" ]]; then
        echo "select '$table', count(*) from $q where \"$key\" <= $maxval;"
      elif [[ "$kind" == "ts" && -n "$maxval" ]]; then
        echo "select '$table', count(*) from $q where \"$key\" <= '$maxval';"
      elif [[ "$kind" == "ts" ]]; then
        echo "select '$table', count(*) from $q where \"$key\" is null;"
      else
        echo "select '$table', count(*) from $q;"
      fi
    done < "$WORK_TMP/restored.txt"
    while IFS='|' read -r n kt kkey kmax kts; do
      grep -qxF "$kt" "$WORK_TMP/live_tables.txt" || continue
      local q; q="$(quote_table "$kt")"
      echo "copy (select '@ids.$n', \"$kkey\" from $q where \"$kkey\" <= $kmax order by 2) to stdout with (delimiter '|');"
      if [[ -n "$DUMP_STARTED" && -n "$kts" ]]; then
        echo "copy (select '@recent.$n', \"$kkey\" from $q where \"$kkey\" <= $kmax and \"$kts\" >= :'dump_started'::timestamptz - make_interval(secs => :in_flight) order by 2) to stdout with (delimiter '|');"
      fi
    done < "$WORK_TMP/keyed.txt"
    if grep -qxF "$PURGE_LINKS_TABLE" "$WORK_TMP/live_tables.txt"; then
      echo "copy (select '@links', event_id from $(quote_table "$PURGE_LINKS_TABLE")) to stdout with (delimiter '|');"
    fi
    echo "commit;"
  } | live_sql -v dump_started="$DUMP_STARTED" -v in_flight="$IN_FLIGHT_SECONDS" > "$WORK_TMP/live.all"
  # An empty live@links means a link table with no rows; no file means live has no link table, so no delete is the
  # adapter's.
  if grep -qxF "$PURGE_LINKS_TABLE" "$WORK_TMP/live_tables.txt"; then : > "$WORK_TMP/live@links"; fi
  awk -F'|' -v d="$WORK_TMP" 'substr($1, 1, 1) == "@" { print $2 > (d "/live" $1); next } { print }' "$WORK_TMP/live.all" \
    > "$WORK_TMP/live.txt"
  rm -f -- "$WORK_TMP/live.all"

  COUNTS_FILE="$WORK_TMP/counts.json"
  local verdict_line verdict summary
  verdict_line="$(python3 - "$WORK_TMP/restored.txt" "$WORK_TMP/live.txt" "$MANIFEST" "$COUNTS_FILE" "$CORE_TABLES" \
    "$WORK_TMP" "$IN_FLIGHT_SECONDS" "$DUMP_STARTED" "$BACKUP_STARTED" <<'PY'
import json, os, sys
restored_path, live_path, manifest_path, out_path, core, work, in_flight, dump_started, backup_started = sys.argv[1:10]
core = core.split()
EVENTS, ARCHIVES = "public.agent_memory_events", "public.agent_memory_payload_archives"
m = json.load(open(manifest_path))
restored, live = {}, {}
for line in open(restored_path):
    t, c, key, kind, mx = (line.rstrip("\n").split("|") + ["", "", "", ""])[:5]
    restored[t] = {"rows": int(c), "key": key or None, "key_max": mx or None,
                   "basis": f"{key} <= restored max" if kind in ("int", "ts") and key else "whole table"}
for line in open(live_path):
    parts = line.rstrip("\n").split("|")
    if len(parts) == 2 and parts[1].isdigit():
        live[parts[0]] = int(parts[1])
keyed = {}
for line in open(os.path.join(work, "keyed.txt")):
    n, t = line.rstrip("\n").split("|")[:2]
    keyed[t] = n

def ids(path):
    """Ascending integer ids, one per line; a missing file (a query that returned no rows) is an empty list."""
    if os.path.exists(path):
        with open(path) as f:
            for line in f:
                if line.strip():
                    yield int(line)

def only_in(dump, live_ids):
    """Merge two ascending id streams: ("dump", id) for an id only the dump has, ("live", id) for one only live has."""
    dump, live_ids = iter(dump), iter(live_ids)
    x, y = next(dump, None), next(live_ids, None)
    while x is not None or y is not None:
        if y is None or (x is not None and x < y):
            yield "dump", x
            x = next(dump, None)
        elif x is None or y < x:
            yield "live", y
            y = next(live_ids, None)
        else:
            x, y = next(dump, None), next(live_ids, None)

owned_events, owned_archives = set(), {}
for line in open(os.path.join(work, "owned.txt")):
    kind, row_id, event_id = line.rstrip("\n").split("|")
    if kind == "E":
        owned_events.add(int(row_id))
    else:
        owned_archives[int(row_id)] = int(event_id)
links_known = os.path.exists(os.path.join(work, "live@links"))
linked = set(ids(os.path.join(work, "live@links")))
purged_ev, purged_ar = (int(v) for v in open(os.path.join(work, "purged.txt")).read().strip().split("|"))

tables, problems, notes = {}, [], []
for t, r in sorted(restored.items()):
    entry = dict(r, live_rows=live.get(t))
    entry["match"] = entry["live_rows"] == r["rows"]
    tables[t] = entry
    if t in keyed and entry["live_rows"] is not None:
        n = keyed[t]
        recent = set(ids(os.path.join(work, f"live@recent.{n}")))
        found = {"deleted_by_capture": 0, "deleted_other": 0, "missing_from_dump": 0, "in_flight_at_dump": 0}
        examples = {"deleted_other": [], "missing_from_dump": []}
        for side, i in only_in(ids(os.path.join(work, f"restored.ids.{n}")), ids(os.path.join(work, f"live@ids.{n}"))):
            if side == "dump":
                owner = (i if i in owned_events else None) if t == EVENTS else owned_archives.get(i) if t == ARCHIVES else None
                kind = "deleted_by_capture" if links_known and owner is not None and owner not in linked else "deleted_other"
            else:
                kind = "in_flight_at_dump" if i in recent else "missing_from_dump"
            found[kind] += 1
            if kind in examples and len(examples[kind]) < 10:
                examples[kind].append(i)
        # The id lists must hold exactly the counted rows, so a list cut short cannot pass.
        listed = (sum(1 for _ in ids(os.path.join(work, f"restored.ids.{n}"))),
                  sum(1 for _ in ids(os.path.join(work, f"live@ids.{n}"))))
        entry.update(found, basis=f"{r['key']} by {r['key']}, up to the restored max")
        entry["ok"] = not (found["deleted_other"] or found["missing_from_dump"]) and listed == (r["rows"], entry["live_rows"])
        if found["deleted_other"]:
            problems.append(f"{t}: {found['deleted_other']} rows of the dump are gone from live and were not removed by "
                            f"the capture adapter's purge (ids {examples['deleted_other']})")
        if found["missing_from_dump"]:
            problems.append(f"{t}: live has {found['missing_from_dump']} rows at or under the restored max that the dump "
                            f"lacks (ids {examples['missing_from_dump']})")
        if listed != (r["rows"], entry["live_rows"]):
            problems.append(f"{t}: the id lists hold {listed[0]} restored and {listed[1]} live rows, the counts "
                            f"{r['rows']} and {entry['live_rows']}")
        if found["deleted_by_capture"]:
            notes.append(f"{t}: {found['deleted_by_capture']} rows deleted from live since the dump by the capture "
                         f"adapter's purge (in the dump it owned them; live has no link to them)")
        if found["in_flight_at_dump"]:
            notes.append(f"{t}: {found['in_flight_at_dump']} rows live created within {in_flight} s before the dump "
                         f"started ({dump_started}), uncommitted at its snapshot")
        continue
    if not entry["match"]:
        (problems if t in core else notes).append(f"{t}: restored {r['rows']} live {entry['live_rows']} ({entry['basis']})")
for t in core:
    if t not in restored:
        problems.append(f"{t}: missing from the restore")
# 1.2.0: the part's checks (rows, fingerprint, values against their SHA-256), written by the shell above.
part_checked = False
for name, target in (("part_problems.txt", problems), ("part_notes.txt", notes)):
    path = os.path.join(work, name)
    if os.path.exists(path):
        lines = [line.strip() for line in open(path) if line.strip()]
        target.extend(lines)
        part_checked = part_checked or bool(lines)
ev = restored.get(EVENTS, {}).get("rows", -1)
ar = restored.get(ARCHIVES, {}).get("rows", -1)
# The manifest counts are read seconds before pg_dump starts; the adapter's purges in between are in its receipts.
for label, have, want, purged in (("events", ev, m["event_count"], purged_ev),
                                  ("payload archives", ar, m["payload_archive_count"], purged_ar)):
    if have >= want:
        continue
    if want - have <= purged:
        notes.append(f"{label} {have} < manifest {want}: the capture adapter's receipts in the dump record {purged} "
                     f"purged since the backup started ({backup_started})")
    else:
        problems.append(f"{label} {have} < manifest {want}"
                        + (f" (the capture adapter's receipts record only {purged} purged since the backup started)" if purged else ""))
out = {"tables": tables, "table_count": len(tables), "manifest_event_count": m["event_count"],
       "manifest_payload_archive_count": m["payload_archive_count"], "restored_event_count": ev,
       "restored_payload_archive_count": ar, "keyed_tables": sorted(keyed), "in_flight_seconds": int(in_flight),
       "dump_started_utc": dump_started or None, "backup_started_utc": backup_started,
       "capture_purged_since_backup_start": {"events": purged_ev, "archives": purged_ar},
       "problems": problems, "notes": notes}
json.dump(out, open(out_path, "w"), indent=2)
parts = []
for t, label in ((EVENTS, "events"), (ARCHIVES, "payload archives")):
    e = tables.get(t, {})
    if "deleted_by_capture" in e:
        parts.append(f"{label} id by id, {e['deleted_by_capture']} deleted since by capture, {e['in_flight_at_dump']} in flight")
if part_checked:
    parts.append("part restored and checked")
summary = "; ".join(parts) if not problems else problems[0] + (f" (and {len(problems) - 1} more)" if len(problems) > 1 else "")
print(("pass" if not problems else "fail") + "\t" + summary)
PY
)"
  verdict="${verdict_line%%$'\t'*}"
  summary="${verdict_line#*$'\t'}"
  python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print("tables=%d events=%d (manifest %d) archives=%d (manifest %d)" % (d["table_count"], d["restored_event_count"], d["manifest_event_count"], d["restored_payload_archive_count"], d["manifest_payload_archive_count"])); [print("  problem:", p) for p in d["problems"]]; [print("  note:", n) for n in d["notes"]]' "$COUNTS_FILE"
  RESULT_WRITTEN=1
  if [[ "$verdict" == "pass" ]]; then
    write_result pass "full restore of $LATEST_ID; every core table matches the live DB ($summary)"
    return 0
  fi
  write_result fail "row counts differ on core tables: $summary"
  return 1
}

case "${1:-}" in
  plan)
    space_math
    (( STAGING_FREE_KB >= SPACE_NEED_KB )) && log "plan: space ok" || log "plan: would refuse (no room for the image and the floor, or for the next nightly)"
    [[ -s "$ACTIVE_FILE" ]] && log "plan: an earlier run left its marker ($(head -n 1 "$ACTIVE_FILE")); a run removes what it names first"
    log "plan: would hash $DUMP, restore it into a throwaway container on a ${IMAGE_GIB} GiB ext4 image at $IMAGE_FILE, count every table, compare with live, delete the image"
    log "plan: $KEYED_TABLES compared id by id; deletes allowed only by the purge of $PURGE_LINKS_TABLE ($PURGE_EVENT_TYPE / $PURGE_SOURCE); in-flight window ${IN_FLIGHT_SECONDS}s"
    ;;
  run)
    mkdir -p "$STATE_DIR"
    rc=0
    flock -o -w "$LOCK_WAIT_SECONDS" -E 75 "$LOCK_FILE" "$(readlink -f "$0")" run-locked || rc=$?
    [[ "$rc" -eq 75 ]] && log "the nightly backup still held $LOCK_FILE after ${LOCK_WAIT_SECONDS}s; test skipped"
    exit "$rc"
    ;;
  run-locked) run_locked ;;
  guard) guard_main "${2:-0}" "${3:-}" ;;
  *) sed -n '2,53p' "$0"; exit 2 ;;
esac
