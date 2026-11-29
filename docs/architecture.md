# Architecture

One PostgreSQL database holds everything. There is no second vector store, no
SQLite side cache and no ORM. All database access is raw, parameterized SQL
through `asyncpg`. `agent_memory.py init` creates and migrates the schema;
`schema/agent_memory_schema.sql` is a `pg_dump --schema-only` of a fresh
`init`, kept for reading.

## Tables

| Table | What it holds |
|---|---|
| `agent_memory_events` | One compact, searchable row per prompt, tool call, lifecycle event, note or document chunk. Has `space`, `agent`, `event_type`, `memory_kind`, `session_id`, `tags`, JSONB `metadata`, a 384-dim `embedding`, and a generated `tsvector`. |
| `agent_memory_payload_archives` | The full redacted hook payload behind each event, zlib-compressed into `BYTEA`, keyed by event id, event UID and SHA-256. Search never reads this table. |
| `agent_memory_spaces` | The project/topic namespaces, with optional parent space and description. |
| `agent_memory_entities`, `_entity_mentions`, `_entity_edges` | A small entity graph. Explicit notes and document chunks populate it; high-volume hook events deliberately do not. |
| `agent_memory_entity_edge_evidence` | The events that back each relation in `_entity_edges` (`relate --evidence-event-id`). A relation with enough evidence events, or a certified one, is confirmed. |
| `agent_memory_certifications` | Events a person confirmed as facts (`certify`). Revoking sets `revoked_at` and keeps the row. A row trigger bumps the event's space mutation counter, so cached searches in that space are recomputed. |
| `agent_memory_event_links` | Explicit links between events. |
| `agent_memory_search_state`, `agent_memory_search_cache` | Revision counters maintained by triggers, plus cached result sets for repeated queries. |
| `agent_memory_space_search_state` | Per-space insert and mutation counters, kept by row triggers on `agent_memory_events`. Cache entries are validated against these, so one space's writes leave other spaces' cached searches valid. |

Indexes: HNSW on `embedding` (cosine), GIN on `search_vector`, GIN trigram on
`content`, GIN on `tags`, B-tree on `(space, created_at)` and friends, and a
partial GIN on `metadata->'identity'` for model/harness filters.

## Write path (hooks)

`agent_memory_hook.py` is what a harness runs on every prompt, tool call and
lifecycle event. It reads the hook JSON from stdin.

1. **Redact.** Structured secret keys (`password`, `api_key`, `authorization`,
   `*_token`, `*_secret`, cookies, ...) are replaced, and free text is scrubbed
   for credential URLs, auth/cookie headers, PEM private keys, JWTs and common
   provider token formats (`ghp_`, `github_pat_`, `sk-`, `xox?-`). Benign names
   like `token_count` are left alone. The redaction version is stamped on each
   archive.
2. **Compact.** Very long strings and `data:*;base64` blobs are replaced in the
   searchable row with a marker carrying the original length and SHA-256. That
   keeps rows under PostgreSQL's 1 MB `tsvector` limit while the full value
   still lives in the archive.
3. **Pick a space.** `--space`, else `AGENT_MEMORY_SPACE`, else a rule from
   `AGENT_MEMORY_WORKSPACE_SPACES`, else `workspace/<last directory of cwd>`.
4. **Attach identity.** Model ID, provider, harness and version, session and
   thread IDs, parent thread, sub-agent ID/path, turn ID, reasoning effort and
   GPU, when the payload or the harness's own transcript reports them. Each
   field records where it came from (`reported`, `configured`, `observed`,
   `unknown`). Model names are never guessed from prompt text.
5. **Commit once.** The compact event and its archive go in one transaction on
   one connection. The event UID is a hash of agent, source, event type,
   session and payload, so a retried hook is a no-op, not a duplicate.
6. **Never block.** Connect, statement, lock and idle-transaction timeouts are
   all bounded (defaults: 2 connect attempts, 4 s each, 15 s per statement,
   3 s per lock). On any failure the complete redacted record is written
   atomically to `logs/pending/` as a zlib file and the hook exits 0 with no
   output. The next successful hook replays one pending record;
   `agent_memory_hook.py --replay-pending` drains the rest.

## Read path (search)

`search` runs in two stages so it stays fast at a million-plus rows:

1. **Candidates.** Each source is a separate query with its own statement
   timeout. A source that runs out of time is skipped, and the search answers
   from the others; such an answer is not cached.
   - Full text: the newest 1,000 matches, then the best 400 of those by
     `ts_rank_cd`. Ranking every match is what used to time out: a common word
     matches 170k+ rows, and ranking reads each row's TOASTed `tsvector`. The
     newest matches come from the newest 20k ids first (a backward primary-key
     walk that stops early); older rows are read through the GIN index alone
     only when that window holds fewer than 400.
   - Vector: up to 400 HNSW nearest neighbours, filtered by space, agent,
     event type, kind and tags, with pgvector's relaxed iterative scan and a
     tuple cap for filtered scans.
   - Certified: the newest certified event ids from `agent_memory_certifications`,
     then those rows by primary key under the same filters, so an old confirmed
     fact is scored even when newer rows fill the other pools. These are two
     plain queries, so no plan walks the events table to find them; with no
     certifications the second query is skipped.
2. **Rerank.** `0.68 x vector similarity + 0.22 x ts_rank_cd + 0.10 x trigram
   similarity`, plus a fixed bonus when every query term matches, so long
   documents are not buried by normalized ranks. Trigram similarity over a
   whole document is the costly part, and it adds at most 0.10, so it is only
   computed for candidates within 0.10 of the top results on the other parts.
   Results under 0.18 are dropped, and identifier-like queries need lexical or
   trigram evidence, so a random vector neighbour can't pose as a match.
   A certified event then gets `AGENT_MEMORY_CERTIFIED_BONUS` (0.20) added,
   only when its score without the bonus (`base_score`) reaches the 0.18
   floor. The partial-score pruning uses a lower bound (bonus only when the
   floor is already reached) and an upper bound (trigram at 0.10, bonus when
   the floor is still reachable), so the bonus never drops a row that belongs
   in the top results.

Search runs with `work_mem` 64 MB (exact GIN bitmaps need no recheck), no
parallel workers (a 64 MB container `/dev/shm` can't hold a parallel bitmap
that size) and no JIT.

Embeddings are computed once at write time and stored; search never re-embeds
the corpus. Repeated queries hit `agent_memory_search_cache`. Row triggers
count inserts and updates/deletes per space in `agent_memory_space_search_state`.
A cache entry stores its space's counts (summed over all spaces for
`--all-spaces`) and the newest id it saw:

- counts unchanged: the cached result is returned as is, whatever other spaces
  wrote;
- only inserts, at most 5,000 of them, all above the stored id (checked by
  counting): the same candidate search runs over just that id range and is
  merged in;
- anything else (an update, a delete, a larger or out-of-order delta): a full
  search.

The global `agent_memory_search_state` revision is still maintained for older
clients; new code does not read it.

`grep` is the audit tool, with no vector scoring. Full-text mode ranks the
newest matches the same way search does. `--contains` (ILIKE) walks 20k-id
slices from the newest and stops when it has enough matches or its budget runs
out; it prints a note on stderr when the budget ran out first. Use it for exact
error strings, IDs and paths.

`trace --event-id N` hydrates the full archived payload for a search hit and
verifies its SHA-256, character count and byte count on the way out.

## The embedder

The built-in embedder is a deterministic feature hash (tokens, character
trigrams and bigrams into 384 dimensions). It needs no GPU, no model server and
no network, and it is fast enough to run inline in every hook. It is lexical,
not neural: it will not match synonyms that share no words. With the full-text
and trigram signals blended in, that has been the right trade for agent work,
where queries are usually error strings, file names, tool names and project
words. A neural embedder can replace `cpu_embedding()` later; that means
re-embedding existing rows, and changing the dimension means altering the
column.

## Documents and media

`ingest-file` / `ingest-path` put files in the same tables as hook events. Each
file gets a `document_asset` event, a `document_chunk` event per chunk (3,500
chars with 350 overlap by default) and a full `document_extraction` archive,
all in one transaction. Supported: text, Markdown, JSON/YAML/XML/HTML, CSV/TSV,
PDF (Poppler, falling back to `pypdf`), DOCX, PPTX, XLSX (`openpyxl`), images
(Pillow metadata), and audio/video (ffprobe metadata). Same-stem sidecars such
as `.txt`, `.md`, `.srt`, `.vtt` and `.json` are indexed with the asset, which
is how transcripts and captions become searchable. Document archives are the
source text and are marked `redacted=false`.

## Identity backfill and recovery

- `backfill-identities` fills in missing model/harness identity on older events
  from the harness transcripts. It previews unless you pass `--apply`, only
  writes missing fields, and never changes content or timestamps.
- `ingest-codex-transcript <file> --apply` recovers prompts, replies and tool
  calls from one Codex session JSONL if its hooks were skipped. Event UIDs are
  stable, so re-running it is safe.
- `ingest-error-log` turns the hook error log into grouped, searchable
  summaries so failures show up in memory too.
