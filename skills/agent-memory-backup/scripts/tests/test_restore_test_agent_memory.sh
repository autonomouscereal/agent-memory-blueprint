#!/usr/bin/env bash
# Tests for restore_test_agent_memory.sh 1.1.0-1.3.0 and backup_agent_memory_pg.sh 3.5.0's split backup, on a small
# synthetic agent_memory on the database host.
# 1.1.0: agent_memory_events and agent_memory_payload_archives id by id, the capture adapter's own purges allowed and
# nothing else, rows in flight at the dump's snapshot, the manifest counts against the adapter's receipts, and the exact
# check kept on the other core tables (scenarios 1-10).
# 3.5.0 / 1.2.0: two-part backups made by the real backup script (SPLIT_TABLE: a new part, an unchanged part reused, a
# changed part, a corrupted part replaced, a value whose stored hash is wrong), restored and checked (11-15), and the
# serving watch that pauses the restore while the served model is slow and resumes it when that clears, on a request
# log in the synthetic container (16-17). 1.3.0: the guardian after a SIGKILL, the space rule (image and nightly one after
# the other), an earlier run's marker, and the nightly refusing safely with a leftover image on a small drive (18-21).
# Unlike the other two suites this one runs the real tools: docker (a synthetic "live" Postgres with no network and its
# data on tmpfs, from TEST_PG_IMAGE or the image of the container named by TEST_IMAGE_FROM), sudo -n for the restore
# test's loop mount, mkfs.ext4 and python3. Both scripts run as renamed copies with every path in a temp dir: their own
# locks, state, destinations, stage, image and mount point; alerts go to no journal. No real backup path, lock or live
# database is read or written.
#   bash scripts/tests/test_restore_test_agent_memory.sh [path/to/restore_test_agent_memory.sh] [path/to/backup_agent_memory_pg.sh]
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$(readlink -f "${1:-$HERE/../restore_test_agent_memory.sh}")"
BACKUP_SCRIPT="$(readlink -f "${2:-$HERE/../backup_agent_memory_pg.sh}")"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/amrt-test.XXXXXX")"
LIVE="amrt-synth-live-$$"
IMAGE="${TEST_PG_IMAGE:-$(docker inspect -f '{{.Config.Image}}' "${TEST_IMAGE_FROM:-agent-memory-postgres}" 2>/dev/null || echo postgres:16)}"
PASS=0
FAIL=0
cleanup() {
  local c
  # docker rm -f exits 0 for a container that is gone, so only one that still exists is named.
  for c in $(grep -ho 'agent-memory-restore-test-[0-9TZ]*' "$WORK"/*.out 2>/dev/null | sort -u); do
    docker inspect "$c" >/dev/null 2>&1 && docker rm -f "$c" >/dev/null 2>&1 && echo "# removed a leftover restore container $c"
  done
  docker rm -f "$LIVE" >/dev/null 2>&1
  # KEEP_LOGS=<dir>: keep every scenario's log there.
  [[ -n "${KEEP_LOGS:-}" ]] && mkdir -p "$KEEP_LOGS" && cp "$WORK"/*.out "$KEEP_LOGS"/ 2>/dev/null
  mountpoint -q "$WORK/mnt" && sudo -n umount "$WORK/mnt"
  for c in $(losetup -j "$WORK/staging/agent-memory-restore-test.ext4" 2>/dev/null | cut -d: -f1); do sudo -n losetup -d "$c"; done
  mountpoint -q "$WORK/lexar" 2>/dev/null && sudo -n umount "$WORK/lexar"
  for c in $(losetup -j "$WORK/lexar.img" 2>/dev/null | cut -d: -f1); do sudo -n losetup -d "$c"; done
  rm -rf -- "$WORK"
}
trap cleanup EXIT

# The scripts under test run as renamed copies, so process checks that look for restore_test_agent_memory.sh or
# backup_agent_memory_pg.sh do not mistake a suite run for the weekly test or the nightly.
mkdir -p "$WORK/bin" "$WORK/staging" "$WORK/mnt" "$WORK/state"
cp "$SCRIPT" "$WORK/bin/rt_under_test.sh"
cp "$BACKUP_SCRIPT" "$WORK/bin/bk_under_test.sh"
chmod +x "$WORK/bin/rt_under_test.sh" "$WORK/bin/bk_under_test.sh"
: > "$WORK/empty.env"

check() {
  local desc="$1"; shift
  if "$@"; then PASS=$((PASS + 1)); echo "ok   - $desc"
  else FAIL=$((FAIL + 1)); echo "FAIL - $desc"; [[ -n "${OUT:-}" ]] && sed 's/^/       | /' "$OUT" | tail -n 25; fi
}
rc_is() { [[ "$RC" == "$1" ]]; }
status_is() { [[ "$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["status"])' "$RESULT" 2>/dev/null)" == "$1" ]]; }
says() { grep -qF -- "$1" "$OUT"; }
no_leftovers() {  # the image, the mount and every restore container the runs named are gone
  local c
  [[ ! -e "$WORK/staging/agent-memory-restore-test.ext4" ]] && ! mountpoint -q "$WORK/mnt" || return 1
  for c in $(grep -ho 'agent-memory-restore-test-[0-9TZ]*' "$WORK"/*.out 2>/dev/null | sort -u); do
    docker inspect "$c" >/dev/null 2>&1 && return 1
  done
  return 0
}

lsql() { docker exec -i "$LIVE" psql -U agent_memory -d agent_memory -v ON_ERROR_STOP=1 -At -q "$@"; }

# A fresh synthetic agent_memory: 40 hook events (id 30 deleted again, a gap the in-flight scenarios fill), 20
# events of the capture adapter with their links and receipts, one archive per event, agent_coordination events and
# messages, and a keyless cache table. Every row was made three hours ago.
new_db() {
  docker exec "$LIVE" psql -U agent_memory -d postgres -q -c 'drop database if exists agent_memory with (force)' \
    -c 'create database agent_memory' >/dev/null || return 1
  lsql >/dev/null <<'SQL'
create table public.agent_memory_events (
  id bigserial primary key, event_uid text unique not null, created_at timestamptz not null default now(),
  space text not null default 'global', session_id text, agent text not null, event_type text not null,
  source text, content text not null);
create table public.agent_memory_payload_archives (
  id bigserial primary key, event_id bigint references public.agent_memory_events(id) on delete cascade,
  event_uid text not null, payload_kind text not null default 'hook_payload', payload bytea not null,
  created_at timestamptz not null default now());
create table public.agent_memory_search_cache (cache_key text primary key, results jsonb);
create schema agent_coordination;
create table agent_coordination.events (id bigserial primary key, kind text not null, created_at timestamptz not null default now());
create table agent_coordination.messages (id bigserial primary key, body text not null, created_at timestamptz not null default now());
create table public.family_ai_capture_v3_sources (source_key text primary key, source_revision bigint not null);
create table public.family_ai_capture_v3_native_links (
  source_key text not null references public.family_ai_capture_v3_sources(source_key), source_revision bigint not null,
  event_id bigint not null, archive_id bigint not null, archive_sha256 text not null,
  primary key (source_key, source_revision, event_id, archive_id));
create table public.family_ai_capture_v3_receipts (
  operation_id uuid primary key, event_id uuid not null unique, source_key text not null, source_revision bigint not null,
  change_sha256 text not null, receipt jsonb not null, created_at timestamptz not null default clock_timestamp());
insert into public.agent_memory_events (event_uid, created_at, agent, event_type, source, content)
  select 'hook-' || g, now() - interval '3 hours', 'ClaudeCode', 'tool_call', 'claude_hook', 'tool call ' || g
  from generate_series(1, 40) g;
insert into public.agent_memory_events (event_uid, created_at, agent, event_type, source, content)
  select 'cap-' || g, now() - interval '3 hours', 'FamilyAI', 'family_ai_source_capture',
         'family_ai_own_install_scoped_adapter', 'Private source audit ' || g
  from generate_series(1, 20) g;
insert into public.agent_memory_payload_archives (event_id, event_uid, payload_kind, payload, created_at)
  select id, event_uid, case when agent = 'FamilyAI' then 'family_ai_source_v3' else 'hook_payload' end,
         convert_to(content, 'UTF8'), created_at from public.agent_memory_events order by id;
insert into public.family_ai_capture_v3_sources select 'src-' || g, 1 from generate_series(1, 20) g;
insert into public.family_ai_capture_v3_native_links
  select 'src-' || substr(e.event_uid, 5), 1, e.id, a.id, md5(e.event_uid)
  from public.agent_memory_events e join public.agent_memory_payload_archives a on a.event_id = e.id
  where e.agent = 'FamilyAI';
insert into public.family_ai_capture_v3_receipts (operation_id, event_id, source_key, source_revision, change_sha256, receipt, created_at)
  select gen_random_uuid(), gen_random_uuid(), 'src-' || g, 1, md5('c' || g),
         '{"status": "captured", "purged": {"events": 0, "archives": 0}}'::jsonb, now() - interval '3 hours'
  from generate_series(1, 20) g;
insert into agent_coordination.events (kind, created_at) select 'k' || g, now() - interval '3 hours' from generate_series(1, 10) g;
insert into agent_coordination.messages (body, created_at) select 'm' || g, now() - interval '3 hours' from generate_series(1, 5) g;
insert into public.agent_memory_search_cache values ('a', '[]'), ('b', '[]'), ('c', '[]');
delete from public.agent_memory_events where id = 30;
SQL
}

# The capture adapter's purge, as native_lifecycle._purge_links and apply_change do it in one transaction: drop the
# sources' links, delete the archives and events no link names any more, add the new revision (unless withdrawn) and a
# receipt with the purged counts. $1 = source numbers re-delivered, $2 = source numbers withdrawn.
capture_purge() {
  local redeliver="$1" withdraw="$2"
  lsql >/dev/null <<SQL
begin;
create temp table k(source_key text, again boolean) on commit drop;
insert into k select 'src-' || x, true from unnest('{${redeliver}}'::int[]) x;
insert into k select 'src-' || x, false from unnest('{${withdraw}}'::int[]) x;
create temp table gone(event_id bigint) on commit drop;
with d as (delete from public.family_ai_capture_v3_native_links l using k where l.source_key = k.source_key returning l.event_id)
insert into gone select event_id from d;
delete from gone where event_id in (select event_id from public.family_ai_capture_v3_native_links);
delete from public.agent_memory_payload_archives where event_id in (select event_id from gone);
delete from public.agent_memory_events where id in (select event_id from gone);
update public.family_ai_capture_v3_sources s set source_revision = source_revision + 1 from k where s.source_key = k.source_key;
insert into public.agent_memory_events (event_uid, agent, event_type, source, content)
  select 'cap2-' || source_key, 'FamilyAI', 'family_ai_source_capture', 'family_ai_own_install_scoped_adapter', 'audit'
  from k where again;
insert into public.agent_memory_payload_archives (event_id, event_uid, payload_kind, payload)
  select e.id, e.event_uid, 'family_ai_source_v3', '\x00' from public.agent_memory_events e
  join k on e.event_uid = 'cap2-' || k.source_key;
insert into public.family_ai_capture_v3_native_links
  select k.source_key, 2, e.id, a.id, 'x' from k join public.agent_memory_events e on e.event_uid = 'cap2-' || k.source_key
  join public.agent_memory_payload_archives a on a.event_id = e.id;
insert into public.family_ai_capture_v3_receipts (operation_id, event_id, source_key, source_revision, change_sha256, receipt)
  select gen_random_uuid(), gen_random_uuid(), k.source_key, 2, 'x',
         jsonb_build_object('purged', jsonb_build_object('events', 1, 'archives', 1)) from k;
commit;
SQL
}

hook_traffic() {  # $1 new hook events with their archives, as the hooks write them after the dump
  lsql >/dev/null <<SQL
with e as (insert into public.agent_memory_events (event_uid, agent, event_type, source, content)
  select 'new-' || md5(random()::text), 'ClaudeCode', 'tool_call', 'claude_hook', 'later' from generate_series(1, $1) returning id, event_uid)
insert into public.agent_memory_payload_archives (event_id, event_uid, payload) select id, event_uid, '\x01' from e;
SQL
}

# Publish a backup of the synthetic DB in DEST: the id's time, the manifest counts, the SQL file $1 (if any, run
# between the counts and pg_dump, as a write that lands there would), started_at, then pg_dump; manifest and pointer.
publish() {
  local between="${1:-}" ts ev ar latest size sha
  DEST="$WORK/dest-$SCEN"; mkdir -p "$DEST/dumps" "$DEST/manifests"
  ts="$(date -u +%Y%m%dT%H%M%SZ)"; ID="agent_memory_$ts"
  ev="$(echo 'select count(*) from public.agent_memory_events;' | lsql)"
  ar="$(echo 'select count(*) from public.agent_memory_payload_archives;' | lsql)"
  latest="$(echo 'select coalesce(max(id), 0) from public.agent_memory_events;' | lsql)"
  [[ -n "$between" ]] && lsql >/dev/null < "$between"
  sleep 1
  STARTED="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  docker exec "$LIVE" pg_dump -U agent_memory -d agent_memory --format=custom --compress=6 --no-owner --no-acl \
    > "$DEST/dumps/$ID.dump"
  size="$(stat -c %s "$DEST/dumps/$ID.dump")"; sha="$(sha256sum "$DEST/dumps/$ID.dump" | awk '{print $1}')"
  cat > "$DEST/manifests/$ID.manifest.json" <<EOF
{"backup_id": "$ID", "started_at_utc": "$STARTED", "size_bytes": $size, "sha256": "$sha", "event_count": $ev,
 "payload_archive_count": $ar, "latest_event_id": $latest, "database_size": "1 MB"}
EOF
  echo "$ID" > "$DEST/latest_backup_id.txt"
  sleep 1
}

run_test() {
  rm -f "$WORK/state/restore-test-latest.json"
  env AGENT_MEMORY_BACKUP_ENV="$WORK/empty.env" DEST_ROOT="$DEST" STAGING_DRIVE="$WORK/staging" MOUNT_DIR="$WORK/mnt" \
    STATE_DIR="$WORK/state" LOCK_FILE="$WORK/test.lock" LOCK_WAIT_SECONDS=5 LIVE_CONTAINER="$LIVE" SERVING_UNIT= \
    LOCAL_MIN_FREE_KB=1048576 IMAGE_EXTRA_GIB=1 CPUS=1 MEMORY=2g RESTORE_TIMEOUT_SECONDS=900 WATCH_INTERVAL_SECONDS=2 "$@" \
    nice -n 10 "$WORK/bin/rt_under_test.sh" run > "$WORK/$SCEN.out" 2>&1
  RC=$?; OUT="$WORK/$SCEN.out"; RESULT="$WORK/state/restore-test-latest.json"
}

echo "# script: $SCRIPT ($(sed -n 's/^VERSION="\(.*\)"$/\1/p' "$SCRIPT"))"
echo "# synthetic live: $LIVE from $IMAGE"
bash -n "$SCRIPT"; check "script parses" true
sudo -n true || { echo "FAIL - sudo -n is needed for the loop mount"; exit 1; }
docker run -d --name "$LIVE" --network none --cpus 1 --memory 2g --tmpfs /var/lib/postgresql/data:rw,size=1200m \
  -e POSTGRES_USER=agent_memory -e POSTGRES_DB=agent_memory -e POSTGRES_HOST_AUTH_METHOD=trust "$IMAGE" >/dev/null ||
  { echo "FAIL - could not start the synthetic live container"; exit 1; }
for _ in $(seq 1 60); do
  docker logs "$LIVE" 2>&1 | grep -q 'PostgreSQL init process complete' && echo 'select 1;' | lsql >/dev/null 2>&1 && break
  sleep 1
done
check "the synthetic live DB answers" bash -c "echo 'select 1;' | docker exec -i $LIVE psql -U agent_memory -d agent_memory -At | grep -qx 1"

# 1. Nothing changes after the dump: pass.
SCEN=clean; new_db; publish; hook_traffic 3; run_test
check "clean: exits 0" rc_is 0
check "clean: result pass" status_is pass
check "clean: the image, mount and container are gone" no_leftovers

# 2. The capture adapter re-delivers sources 1-3 and withdraws source 4 after the dump, and the hooks keep writing.
#    1.0.3 failed this ("row counts differ on core tables"): live holds 4 fewer of the dumped events and archives.
SCEN=capture; new_db; publish; capture_purge 1,2,3 4; hook_traffic 5; run_test
check "capture purge after the dump: exits 0" rc_is 0
check "capture purge after the dump: result pass" status_is pass
check "capture purge after the dump: 4 events deleted by the purge are noted" \
  says "public.agent_memory_events: 4 rows deleted from live since the dump by the capture adapter's purge"
check "capture purge after the dump: 4 archives deleted by the purge are noted" \
  says "public.agent_memory_payload_archives: 4 rows deleted from live since the dump by the capture adapter's purge"
check "capture purge after the dump: the result's detail counts them" \
  bash -c "grep -q 'events id by id, 4 deleted since by capture, 0 in flight' '$RESULT'"

# 3. A hook event (not the adapter's) is deleted from live after the dump: fail.
SCEN=hookdel; new_db; publish; echo 'delete from public.agent_memory_events where id = 7;' | lsql; run_test
check "hook event deleted after the dump: exits 1" rc_is 1
check "hook event deleted after the dump: result fail" status_is fail
check "hook event deleted after the dump: named as not the purge's" \
  says "public.agent_memory_events: 1 rows of the dump are gone from live and were not removed by the capture adapter's purge (ids [7])"

# 4. One of the adapter's events is deleted while its link stays (not the purge's way): fail.
SCEN=linkkept; new_db; publish
echo "delete from public.agent_memory_events where event_uid = 'cap-5';" | lsql; run_test
check "capture event deleted with its link kept: exits 1" rc_is 1
check "capture event deleted with its link kept: result fail" status_is fail
check "capture event deleted with its link kept: named as not the purge's" \
  says "public.agent_memory_events: 1 rows of the dump are gone from live and were not removed by the capture adapter's purge"

# 5. Live has an old row at an id inside the dumped range that the dump lacks: fail.
SCEN=missing; new_db; publish
lsql >/dev/null <<'SQL'
insert into public.agent_memory_events (id, event_uid, created_at, agent, event_type, source, content)
  values (30, 'hook-30', now() - interval '3 hours', 'ClaudeCode', 'tool_call', 'claude_hook', 'tool call 30');
SQL
run_test
check "an old row the dump lacks: exits 1" rc_is 1
check "an old row the dump lacks: result fail" status_is fail
check "an old row the dump lacks: named" \
  says "public.agent_memory_events: live has 1 rows at or under the restored max that the dump lacks (ids [30])"

# 6. The same row, made 60 s before the dump started (its transaction still open at pg_dump's snapshot): pass.
SCEN=inflight; new_db; publish
lsql >/dev/null <<SQL
insert into public.agent_memory_events (id, event_uid, created_at, agent, event_type, source, content)
  values (30, 'hook-30', timestamptz '$STARTED' - interval '60 seconds', 'ClaudeCode', 'tool_call', 'claude_hook', 'late');
SQL
run_test
check "a row in flight at the dump: exits 0" rc_is 0
check "a row in flight at the dump: result pass" status_is pass
check "a row in flight at the dump: noted" says "public.agent_memory_events: 1 rows live created within 900 s before the dump started"

# 7. The adapter purges two sources between the manifest counts and pg_dump: the restore is 2 under the manifest, and
#    its receipts in the dump record the 2 purges. 1.0.3 failed this ("events N < manifest M").
SCEN=between; new_db
cat > "$WORK/between-capture.sql" <<'SQL'
begin;
create temp table gone(event_id bigint) on commit drop;
with d as (delete from public.family_ai_capture_v3_native_links where source_key in ('src-8', 'src-9') returning event_id)
insert into gone select event_id from d;
delete from public.agent_memory_payload_archives where event_id in (select event_id from gone);
delete from public.agent_memory_events where id in (select event_id from gone);
insert into public.family_ai_capture_v3_receipts (operation_id, event_id, source_key, source_revision, change_sha256, receipt)
  select gen_random_uuid(), gen_random_uuid(), s, 2, 'x', '{"purged": {"events": 1, "archives": 1}}'::jsonb
  from unnest(array['src-8', 'src-9']) s;
commit;
SQL
publish "$WORK/between-capture.sql"; run_test
check "capture purge between the counts and pg_dump: exits 0" rc_is 0
check "capture purge between the counts and pg_dump: result pass" status_is pass
check "capture purge between the counts and pg_dump: noted against the receipts" \
  says "events 57 < manifest 59: the capture adapter's receipts in the dump record 2 purged since the backup started"

# 8. Two hook events are deleted between the counts and pg_dump (no receipts): fail.
SCEN=betweenhook; new_db
echo 'delete from public.agent_memory_events where id in (3, 4);' > "$WORK/between-hook.sql"
publish "$WORK/between-hook.sql"; run_test
check "hook rows deleted between the counts and pg_dump: exits 1" rc_is 1
check "hook rows deleted between the counts and pg_dump: result fail" status_is fail
check "hook rows deleted between the counts and pg_dump: named" says "problem: events 57 < manifest 59"

# 9. agent_coordination.messages loses a row after the dump: the exact check still fails it.
SCEN=coord; new_db; publish; echo 'delete from agent_coordination.messages where id = 2;' | lsql; run_test
check "a coordination message deleted after the dump: exits 1" rc_is 1
check "a coordination message deleted after the dump: result fail" status_is fail
check "a coordination message deleted after the dump: named" says "problem: agent_coordination.messages: restored 5 live 4"

# ---- 3.5.0 / 1.2.0: two-part backups made by the backup script, restored by the restore test ----------------------
SPLIT_ENV=(SPLIT_TABLE=public.family_ai_capture_v3_carrier_chunks "SPLIT_FINGERPRINT_COLUMNS=carrier_key ordinal chunk_sha256")
RESTORE_SPLIT_ENV=("${SPLIT_ENV[@]}" "SPLIT_PAYLOAD_SHA_COLUMNS=payload chunk_sha256")

# media_tables <carriers> <chunks each> <bytes a chunk>: the capture's carrier and chunk tables, new carriers each call;
# a chunk's chunk_sha256 is the SHA-256 of its payload (a repeated md5, so the dumps stay small).
media_tables() {
  lsql >/dev/null <<SQL
create table if not exists public.family_ai_capture_v3_carriers (carrier_key text primary key, byte_size bigint not null,
  storage text not null default 'chunked', created_at timestamptz not null default clock_timestamp());
create table if not exists public.family_ai_capture_v3_carrier_chunks (
  carrier_key text not null references public.family_ai_capture_v3_carriers(carrier_key) on delete cascade,
  ordinal integer not null, chunk_sha256 text not null, payload bytea not null, primary key (carrier_key, ordinal));
insert into public.family_ai_capture_v3_carriers (carrier_key, byte_size)
  select 'c' || g || '-' || md5(random()::text), $2 * $3 from generate_series(1, $1) g;
insert into public.family_ai_capture_v3_carrier_chunks (carrier_key, ordinal, chunk_sha256, payload)
  select c.carrier_key, o, encode(sha256(p), 'hex'), p
    from public.family_ai_capture_v3_carriers c cross join generate_series(0, $2 - 1) o
    cross join lateral (select convert_to(left(repeat(md5(c.carrier_key || o::text), $3 / 32 + 1), $3), 'UTF8') as p) x
   where not exists (select 1 from public.family_ai_capture_v3_carrier_chunks k where k.carrier_key = c.carrier_key);
SQL
}

run_backup() {  # the renamed backup script with SPLIT_TABLE against the synthetic live DB, publishing in $WORK/bk
  mkdir -p "$WORK/bk/dest" "$WORK/bk/staging" "$WORK/bk/state" "$WORK/bk/logs"
  env AGENT_MEMORY_BACKUP_ENV="$WORK/empty.env" CONTAINER_NAME="$LIVE" MOUNTPOINT=/ DEST_LOCAL=1 \
    DEST_ROOT="$WORK/bk/dest" LOCAL_STAGING="$WORK/bk/staging" STATE_DIR="$WORK/bk/state" LOG_DIR="$WORK/bk/logs" \
    LOCK_FILE="$WORK/bk/backup.lock" LOCAL_MIN_FREE_KB=1048576 FREE_CHECK_PATHS=/ ALERT_SYSLOG=0 \
    CAPACITY_PROBE_DELAY_SECONDS=0 "${SPLIT_ENV[@]}" "$@" \
    nice -n 10 "$WORK/bin/bk_under_test.sh" run > "$WORK/bk-$SCEN.out" 2>&1
  BK_RC=$?; OUT="$WORK/bk-$SCEN.out"
  BK_ID="$(tr -d '\n' < "$WORK/bk/dest/latest_backup_id.txt" 2>/dev/null)"
}
bk_rc_is() { [[ "$BK_RC" == "$1" ]]; }
part_of() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("split_part_id") or "")' "$WORK/bk/dest/manifests/$1.manifest.json" 2>/dev/null; }
count_files() { find "$WORK/bk/dest/$1" -maxdepth 1 -name 'agent_memory_*.dump' | wc -l; }
one_and_one() { [[ "$(count_files dumps)" == 1 && "$(count_files parts)" == 1 ]]; }
main_has_no_chunk_data() { ! grep -q 'TABLE DATA public family_ai_capture_v3_carrier_chunks ' "$WORK/bk/dest/restore-lists/$BK_ID.restore.list"; }
part_has_chunk_data() { grep -q 'TABLE DATA public family_ai_capture_v3_carrier_chunks ' "$WORK/bk/dest/parts/$(part_of "$BK_ID").restore.list"; }
split_restore() { DEST="$WORK/bk/dest"; run_test "${RESTORE_SPLIT_ENV[@]}" "$@"; }

# 11. The first backup with SPLIT_TABLE: a main dump without the chunks' data and a new part with only that data.
SCEN=split1; new_db; media_tables 5 4 65536; run_backup
P1="$(part_of "$BK_ID")"
check "split, first backup: exits 0" bk_rc_is 0
check "split, first backup: a new part" says "needs a new part"
check "split, first backup: the part is this backup's own" test -n "$P1" -a "$P1" = "$BK_ID"
check "split, first backup: one main dump and one part are published" one_and_one
check "split, first backup: the main dump holds no chunk data" main_has_no_chunk_data
check "split, first backup: the part holds the chunk data" part_has_chunk_data
split_restore
check "split, first backup restored: exits 0" rc_is 0
check "split, first backup restored: result pass" status_is pass
check "split, first backup restored: the part hashed against its manifest" says "part sha256 matches its manifest (20 rows"
check "split, first backup restored: the restored table equals the part's manifest" says "20 rows, fingerprint equal to its manifest"
check "split, first backup restored: every value matches its stored SHA-256" says "every one of 20 values matches its stored SHA-256"

# 12. The chunks did not change: the next backup pairs with the same part, and only the old main dump is deleted.
SCEN=split2; B1="$BK_ID"; hook_traffic 2; run_backup
check "split, unchanged: exits 0" bk_rc_is 0
check "split, unchanged: the published part is verified and reused" says "is unchanged since part $P1"
check "split, unchanged: the new backup names that part" test "$(part_of "$BK_ID")" = "$P1"
check "split, unchanged: the previous main dump is gone, one of each left" bash -c "[[ ! -e '$WORK/bk/dest/dumps/$B1.dump' && \$(find '$WORK/bk/dest/dumps' '$WORK/bk/dest/parts' -name '*.dump' | wc -l) == 2 ]]"
split_restore
check "split, unchanged backup restored: result pass" status_is pass
check "split, unchanged: the next nightly's space need leaves the part out" says "unchanged, so the next nightly reuses the part"

# 13. A new carrier: the next backup dumps a new part, and the old part goes only after the new pair is published.
SCEN=split3; media_tables 1 3 65536; run_backup
P3="$(part_of "$BK_ID")"
check "split, changed: exits 0" bk_rc_is 0
check "split, changed: a new part" says "needs a new part"
check "split, changed: the backup names its own new part" test "$P3" = "$BK_ID"
check "split, changed: the old part is deleted after the publish" bash -c "[[ ! -e '$WORK/bk/dest/parts/$P1.dump' ]] && grep -q 'deleted superseded part: .*$P1.dump' '$OUT'"
check "split, changed: one main dump and one part are published" one_and_one
split_restore
check "split, changed backup restored: result pass" status_is pass
check "split, changed backup restored: 23 values checked" says "every one of 23 values matches its stored SHA-256"

# 14. The published part is damaged: the restore test fails on its hash, and the next backup dumps a new part.
SCEN=split4a; printf 'X' | dd of="$WORK/bk/dest/parts/$P3.dump" bs=1 seek=100 conv=notrunc status=none
split_restore
check "split, damaged part: the restore test fails" rc_is 1
check "split, damaged part: named" says "part $P3: sha256 differs from its manifest"
SCEN=split4b; run_backup
check "split, damaged part: the next backup exits 0" bk_rc_is 0
check "split, damaged part: the reused part's verify fails" says "verify published part $P3: sha256 mismatch"
check "split, damaged part: a new part is dumped" test "$(part_of "$BK_ID")" = "$BK_ID"
check "split, damaged part: the damaged part is deleted" test ! -e "$WORK/bk/dest/parts/$P3.dump"
split_restore
check "split, damaged part replaced: restore passes" status_is pass

# 15. A stored value whose hash is wrong reaches the part: the restore test's value check fails it.
SCEN=split5
lsql >/dev/null <<'SQL'
insert into public.family_ai_capture_v3_carriers (carrier_key, byte_size) values ('bad-carrier', 5);
insert into public.family_ai_capture_v3_carrier_chunks values ('bad-carrier', 0, repeat('0', 64), '\x0102030405');
SQL
run_backup
split_restore
check "split, a value with a wrong hash: the restore test fails" rc_is 1
check "split, a value with a wrong hash: named" says "1 of 24 restored values differ from their stored SHA-256"
echo "delete from public.family_ai_capture_v3_carriers where carrier_key = 'bad-carrier';" | lsql

# ---- 1.2.0: the serving watch pauses the restore and resumes it (request log in the synthetic container) -----------
docker exec "$LIVE" psql -U agent_memory -d postgres -q -c 'drop database if exists srv_log' -c 'create database srv_log' >/dev/null
docker exec -i "$LIVE" psql -U agent_memory -d srv_log -v ON_ERROR_STOP=1 -q >/dev/null <<'SQL'
create table request_log (id bigserial primary key, service text not null, request_id uuid not null default gen_random_uuid(),
  outcome text, received_at timestamptz not null, first_token_at timestamptz, finished_at timestamptz,
  prompt_tokens integer, completion_tokens integer, timings jsonb);
create index on request_log (service, received_at desc);
SQL
# plant_answers <n> <tok/s> <seconds from now to the first finish> <seconds between finishes>: answers of 200 tokens
# that each ran alone (1.5 s of writing, no overlap) and read 500 tokens anew.
plant_answers() {
  docker exec -i "$LIVE" psql -U agent_memory -d srv_log -v ON_ERROR_STOP=1 -q >/dev/null <<SQL
insert into request_log (service, outcome, received_at, first_token_at, finished_at, prompt_tokens, completion_tokens, timings)
select 'strata', 'ok', f - interval '3 seconds', f - interval '1.5 seconds', f, 1500, 200,
       jsonb_build_object('predicted_n', 200, 'predicted_ms', round(200000.0 / $2), 'prompt_n', 500, 'cache_n', 1000)
  from (select now() + make_interval(secs => $3 + g * $4) as f from generate_series(0, $1 - 1) g) x;
SQL
}
wait_for() {  # wait_for <file> <text> <seconds>
  local i
  for ((i = 0; i < $3; i++)); do grep -qF -- "$2" "$1" 2>/dev/null && return 0; sleep 1; done
  return 1
}
run_restore_bg() {  # the restore test in the background; RT_PID, OUT, RESULT
  ( split_restore SERVING_LOG_DB=srv_log WATCH_INTERVAL_SECONDS=1 CPUS=0.25 "$@"; echo "$RC" > "$WORK/$SCEN.rc" ) &
  RT_PID=$!; OUT="$WORK/$SCEN.out"; RESULT="$WORK/state/restore-test-latest.json"
}
rc_file_is() { [[ "$(cat "$WORK/$SCEN.rc" 2>/dev/null)" == "$1" ]]; }
json_int() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get(sys.argv[2], 0))' "$RESULT" "$1" 2>/dev/null; }

# 16. 150 chunks of 1 MiB so the restore takes a while on 0.25 CPU; 30 fast answers in the baseline. Once pg_restore
#     runs, slow answers arrive (the restore pauses), then fast ones (it resumes), and the test passes.
SCEN=watch1; media_tables 1 150 1048576; run_backup
check "watch: the backup with a 150 MiB part exits 0" bk_rc_is 0
plant_answers 30 95 -6000 60
run_restore_bg
wait_for "$OUT" "pg_restore -j 2 of" 180
plant_answers 6 20 2 3
check "watch: slow answers pause the restore" wait_for "$OUT" "paused the restore (pause 1" 90
plant_answers 12 95 1 2
check "watch: faster answers resume it" wait_for "$OUT" "resumed the restore" 120
wait "$RT_PID"
check "watch: the test then passes" status_is pass
check "watch: the result counts the pause" test "$(json_int pg_restore_pauses)" -ge 1
check "watch: the result counts paused time" test "$(json_int pg_restore_paused_seconds)" -ge 1

# 17. Slow answers that do not clear: the restore stays paused until the restore phase's limit, then the test stops with
#     result aborted, the container is thawed and removed.
SCEN=watch2
run_restore_bg TEST_LIMIT_SECONDS=90 TEST_LIMIT_RESERVE_SECONDS=0
wait_for "$OUT" "pg_restore -j 2 of" 180
plant_answers 40 20 1 2
wait "$RT_PID"
check "watch, never clears: exits 2" rc_file_is 2
check "watch, never clears: result aborted" status_is aborted
check "watch, never clears: named" says "did not finish before the test's limit"
check "watch, never clears: the frozen container was thawed to stop the restore" says "to stop the restore"
check "watch, never clears: the container, image and mount are gone" no_leftovers

# ---- 1.3.0: the image and the next nightly one after the other; cleanup on every way a run can end -----------------
# 18. SIGKILL mid-restore (what the cron's timeout --kill-after does to the whole run): the guardian, outside the
#     run's process group, removes the container, mount, loop device and image and records a fail result.
SCEN=killed
run_restore_bg
wait_for "$OUT" "pg_restore -j 2 of" 180
for p in $(pgrep -f "$WORK/bin/rt_under_test.sh run"); do kill -KILL "$p" 2>/dev/null; done
wait "$RT_PID"
check "killed run: the guardian finishes" wait_for "$OUT" "guard: done" 90
check "killed run: the guardian removed the container" says "guard: removed container"
check "killed run: the guardian deleted the image" says "guard: deleted image"
check "killed run: nothing is left" no_leftovers
check "killed run: the run marker is gone" test ! -e "$WORK/state/restore-test-active.txt"
check "killed run: a fail result says it was killed" bash -c "grep -q 'was killed before it finished' '$WORK/state/restore-test-latest.json'"

# 19. The space rule, with df answering a chosen free space for the staging drive (image 2 GiB, floor 10 GiB): one
#     KiB over image + floor is enough although image + nightly need is not (1.2.0's sum refused that); one MiB under
#     image + floor refuses, before anything is created.
mkdir -p "$WORK/fakebin"
cat > "$WORK/fakebin/df" <<EOF
#!/usr/bin/env bash
if [[ "\${@: -1}" == "$WORK/staging" && -n "\${FAKE_FREE_KB:-}" ]]; then
  echo "Filesystem 1024-blocks Used Available Capacity Mounted on"; echo "fake 999999999 1 \$FAKE_FREE_KB 1% $WORK/staging"
else exec /usr/bin/df "\$@"; fi
EOF
chmod +x "$WORK/fakebin/df"
FLOOR_KB=10485760; DURING_KB=$(( 2 * 1048576 + FLOOR_KB ))
SCEN=space_ok; split_restore PATH="$WORK/fakebin:$PATH" FAKE_FREE_KB=$(( DURING_KB + 1 )) LOCAL_MIN_FREE_KB=$FLOOR_KB
check "space, one KiB over image + floor: the test runs and passes" status_is pass
check "space, one KiB over image + floor: the rule says it fits" says "space: needs 12 GiB free: the larger of image + floor (12 GiB, during the test)"
SCEN=space_short; split_restore PATH="$WORK/fakebin:$PATH" FAKE_FREE_KB=$(( DURING_KB - 1024 )) LOCAL_MIN_FREE_KB=$FLOOR_KB
check "space, under image + floor: exits 1" rc_is 1
check "space, under image + floor: named" says "the test needs 12 GiB (image + floor 12 GiB now"
check "space, under image + floor: no guardian, image or mount was made" bash -c "! grep -q 'guardian started' '$OUT'"

# 20. A marker left by a run that never cleaned up (a machine crash: no guardian either), naming an image: the next
#     run removes it first and then runs.
SCEN=stale
printf 'agent-memory-restore-test-19990101T000000Z\n%s\n%s\n1\n' "$WORK/staging/agent-memory-restore-test.ext4" "$WORK/mnt" \
  > "$WORK/state/restore-test-active.txt"
head -c 1048576 /dev/zero > "$WORK/staging/agent-memory-restore-test.ext4"
split_restore
check "stale marker: the earlier run's leftovers are removed first" says "an earlier run (agent-memory-restore-test-19990101T000000Z) left its marker"
check "stale marker: its image was deleted" says "deleted image $WORK/staging/agent-memory-restore-test.ext4"
check "stale marker: the test then passes" status_is pass
check "stale marker: no marker is left" test ! -e "$WORK/state/restore-test-active.txt"

# 21. The nightly with a restore image left on its drive (a 3 GiB filesystem standing in for the Lexar): it refuses
#     at its own space check, keeps the published backup (which still verifies) and raises an alert; with the image
#     gone it runs again.
SCEN=leftover
truncate -s 3G "$WORK/lexar.img" && mkfs.ext4 -q -F "$WORK/lexar.img"
LEX_DEV="$(sudo -n losetup --find --show "$WORK/lexar.img")"
mkdir -p "$WORK/lexar" && sudo -n mount "$LEX_DEV" "$WORK/lexar" && sudo -n chown "$(id -u):$(id -g)" "$WORK/lexar"
lex_env=(MOUNTPOINT="$WORK/lexar" DEST_ROOT="$WORK/lexar/dest" LOCAL_STAGING="$WORK/lexar/staging" STATE_DIR="$WORK/lexar-state"
         FREE_CHECK_PATHS="$WORK/lexar" MIN_SYSTEM_FREE_KB=102400)
lex_pointer() { tr -d '\n' < "$WORK/lexar/dest/latest_backup_id.txt" 2>/dev/null; }
run_backup "${lex_env[@]}" LOCAL_MIN_FREE_KB=1048576
L1="$(lex_pointer)"
check "leftover: the first backup on the small drive publishes" bash -c "[[ '$BK_RC' == 0 && -n '$L1' ]]"
FLOOR_LEX=$(( $(df -Pk "$WORK/lexar" | awk 'NR == 2 { print $4 }') - 307200 ))
fallocate -l 600M "$WORK/lexar/agent-memory-restore-test.ext4"
run_backup "${lex_env[@]}" LOCAL_MIN_FREE_KB=$FLOOR_LEX
check "leftover: the nightly exits 1" bk_rc_is 1
check "leftover: it refuses at its own space check" says "local staging would drop below LOCAL_MIN_FREE_KB"
check "leftover: it dumped nothing" bash -c "! grep -q 'creating local custom-format' '$OUT'"
check "leftover: the published backup is kept" test "$(lex_pointer)" = "$L1"
check "leftover: an alert says the previous backup was kept" bash -c "grep -q 'the previously published backup was kept' '$WORK/lexar-state/alert.json'"
env AGENT_MEMORY_BACKUP_ENV="$WORK/empty.env" CONTAINER_NAME="$LIVE" DEST_LOCAL=1 "${lex_env[@]}" "${SPLIT_ENV[@]}" \
  LOG_DIR="$WORK/bk/logs" LOCK_FILE="$WORK/bk/backup.lock" "$WORK/bin/bk_under_test.sh" verify > "$WORK/leftover-verify.out" 2>&1
check "leftover: the kept backup and its part still verify" test "$?" = 0
rm -f "$WORK/lexar/agent-memory-restore-test.ext4"
SCEN=leftover2; run_backup "${lex_env[@]}" LOCAL_MIN_FREE_KB=$FLOOR_LEX
check "leftover removed: the nightly runs again" bash -c "[[ '$BK_RC' == 0 && '$(lex_pointer)' != '$L1' ]]"
sudo -n umount "$WORK/lexar" && sudo -n losetup -d "$LEX_DEV" && rm -f "$WORK/lexar.img"

# 10. The adapter purges source 6 after the dump, then its link table is dropped from live: with no live link table
#     nothing shows the delete was its purge, so the test fails.
SCEN=nolinks; new_db; publish; capture_purge '' 6
echo 'drop table public.family_ai_capture_v3_native_links;' | lsql; run_test
check "capture rows deleted and the live link table gone: exits 1" rc_is 1
check "capture rows deleted and the live link table gone: result fail" status_is fail
check "capture rows deleted and the live link table gone: named as not the purge's" \
  says "public.agent_memory_events: 1 rows of the dump are gone from live and were not removed by the capture adapter's purge (ids [46])"
check "every run left no image, mount or container" no_leftovers

echo "# passed $PASS failed $FAIL"
[[ "$FAIL" == 0 ]]
