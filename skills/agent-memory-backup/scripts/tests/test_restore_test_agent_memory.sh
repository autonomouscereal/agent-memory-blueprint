#!/usr/bin/env bash
# Tests for restore_test_agent_memory.sh's comparison with the live DB (1.1.0, 2026-12-02): agent_memory_events and
# agent_memory_payload_archives id by id, the capture adapter's own purges allowed and nothing else, rows in flight at
# the dump's snapshot, the manifest counts against the adapter's receipts, and the exact check kept on the other core
# tables. Unlike the other two suites this one runs the real tools on the database host, on a small synthetic
# agent_memory: docker (a synthetic "live" Postgres with no network and its data on tmpfs, from TEST_PG_IMAGE or the
# image of the container named by TEST_IMAGE_FROM), sudo -n for the script's loop mount, mkfs.ext4 and python3.
# Each scenario builds the synthetic DB, publishes a dump with a manifest the way backup_agent_memory_pg.sh does
# (counts, then started_at, then pg_dump), changes live as the scenario says, and runs `run` of a renamed copy of the
# script under test with every path in a temp dir: its own lock, state, destination, image and mount point, and the
# serving watch off. No real backup path, lock or live database is read or written.
#   bash scripts/tests/test_restore_test_agent_memory.sh [path/to/restore_test_agent_memory.sh]
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT="$(readlink -f "${1:-$HERE/../restore_test_agent_memory.sh}")"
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
  mountpoint -q "$WORK/mnt" && sudo -n umount "$WORK/mnt"
  for c in $(losetup -j "$WORK/staging/agent-memory-restore-test.ext4" 2>/dev/null | cut -d: -f1); do sudo -n losetup -d "$c"; done
  rm -rf -- "$WORK"
}
trap cleanup EXIT

# The script under test runs as a renamed copy, so process checks that look for restore_test_agent_memory.sh do not
# mistake a suite run for the weekly test.
mkdir -p "$WORK/bin" "$WORK/staging" "$WORK/mnt" "$WORK/state"
cp "$SCRIPT" "$WORK/bin/rt_under_test.sh"
chmod +x "$WORK/bin/rt_under_test.sh"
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
    LOCAL_MIN_FREE_KB=1048576 IMAGE_EXTRA_GIB=1 CPUS=1 MEMORY=2g RESTORE_TIMEOUT_SECONDS=900 \
    nice -n 10 "$WORK/bin/rt_under_test.sh" run > "$WORK/$SCEN.out" 2>&1
  RC=$?; OUT="$WORK/$SCEN.out"; RESULT="$WORK/state/restore-test-latest.json"
}

echo "# script: $SCRIPT ($(sed -n 's/^VERSION="\(.*\)"$/\1/p' "$SCRIPT"))"
echo "# synthetic live: $LIVE from $IMAGE"
bash -n "$SCRIPT"; check "script parses" true
sudo -n true || { echo "FAIL - sudo -n is needed for the loop mount"; exit 1; }
docker run -d --name "$LIVE" --network none --cpus 1 --memory 1g --tmpfs /var/lib/postgresql/data:rw,size=512m \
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
