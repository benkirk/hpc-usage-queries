# QHist Queries

A SQLite/PostgreSQL database and Python toolkit for collecting and analyzing historical job data from NCAR's Casper and Derecho supercomputing resources.

## Overview

This project parses PBS accounting logs from NCAR's HPC systems, stores records in local databases, and provides a foundation for usage analysis.

**Features:**
- Optimized schema with normalization and composite indexes (5-10× query speed)
- Separate database per machine for independent management
- Pre-computed charging calculations in materialized table (`qos_factor` support built in)
- Bulk sync with duplicate detection and foreign key resolution
- Handles job arrays (e.g., `6049117[28]`)
- Python query interface for common usage analysis patterns
- Daily summary tables for fast historical queries
- SQLite (default) and PostgreSQL backends

## Quick Start

**SQLite (default)** — no server required:
```bash
# Initialize databases (creates casper.db and derecho.db)
make init-db

# Sync a date range
jobhist sync -m derecho -l ./data/pbs_logs/derecho --start 2025-08-01 --end 2025-11-23

# Run history/resource reports
jobhist history --start-date 2025-11-01 --end-date 2025-11-30 daily-summary
jobhist resource --start-date 2025-11-01 --end-date 2025-11-30 cpu-job-sizes
```

**PostgreSQL** — shared server, same commands:
```bash
# Install the postgres extras and start a server (or use compose.yaml)
pip install 'hpc-usage-queries[postgres]'
docker compose up -d          # starts postgres:18 on localhost:5432

# Point the tool at it (copy .env.example → .env and fill in credentials)
export JOB_HISTORY_DB_BACKEND=postgres
export JOB_HISTORY_PG_PASSWORD=...

# Initialize, as the database owner (creates derecho_jobs / casper_jobs if missing)
jobhist-sync -m derecho --init-db
jobhist-sync -m casper --init-db

# Everything else is identical
jobhist sync -m derecho -l ./data/pbs_logs/derecho --start 2025-08-01 --end 2025-11-23
```

### Roles (PostgreSQL)

A routine sync never runs DDL. It checks the schema (`check_db`: every table plus the
`trg_ensure_job_charge` trigger) and exits 2 with "run `jobhist-sync --init-db`" when
something is missing. So it runs as a DML-only role, and only a schema change needs the owner:

| role | runs | needs |
|---|---|---|
| owner (`postgres` on csg-postgres) | `jobhist-sync --init-db`, once per schema change | owns the tables and `fn_ensure_job_charge`; CREATEDB for a new database |
| `jobhist_writer` | every `jobhist-sync` | the grants below |
| `pguser` | readers (SAM accounting, the webapp jobs plugin) | SELECT |

Apply in each of `casper_jobs` and `derecho_jobs`, as the owner:

```sql
CREATE ROLE jobhist_writer LOGIN PASSWORD '...';   -- once per cluster
GRANT CONNECT ON DATABASE derecho_jobs TO jobhist_writer;
GRANT USAGE ON SCHEMA public TO jobhist_writer;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO jobhist_writer;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO jobhist_writer;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO jobhist_writer;
ALTER DEFAULT PRIVILEGES FOR ROLE postgres IN SCHEMA public
    GRANT USAGE, SELECT ON SEQUENCES TO jobhist_writer;
```

`fn_ensure_job_charge` is not `SECURITY DEFINER`, so it runs as the inserting role, and the
`job_charges` table grant covers it. SQLite has no roles: a missing `.db` file is still
initialized on first sync.

## Configuration

| Variable | Default | Purpose |
|----------|---------|---------|
| `JOB_HISTORY_DB_BACKEND` | `sqlite` | `sqlite` or `postgres` |
| `JOB_HISTORY_DATA_DIR` | `data/` | SQLite: directory for `{machine}.db` files |
| `QHIST_DERECHO_DB` | `{data_dir}/derecho.db` | SQLite: override Derecho DB path |
| `QHIST_CASPER_DB` | `{data_dir}/casper.db` | SQLite: override Casper DB path |
| `JOB_HISTORY_PG_HOST` | `localhost` | PostgreSQL host |
| `JOB_HISTORY_PG_PORT` | `5432` | PostgreSQL port |
| `JOB_HISTORY_PG_USER` | `postgres` | PostgreSQL user |
| `JOB_HISTORY_PG_PASSWORD` | — | PostgreSQL password |
| `JOB_HISTORY_PG_DERECHO_DB` | `derecho_jobs` | Override Derecho database name |
| `JOB_HISTORY_PG_CASPER_DB` | `casper_jobs` | Override Casper database name |
| `JOB_HISTORY_PG_REQUIRE_SSL` | `false` | Require SSL/TLS for PostgreSQL |
| `JOB_HISTORY_PG_CONNECT_TIMEOUT` | `10` | Seconds to connect before failing (0 = no limit) |
| `JOB_HISTORY_SITE_TIMEZONE` | `America/Denver` | IANA timezone for day boundaries in daily_summary and --recalculate |

Copy `.env.example` → `.env` for non-default configuration.

## Project Structure

```
job_history/
  __init__.py              Public API surface
  exporters.py             Legacy file-format writers (DAT/JSON/CSV/MD).
                             Wrapped by cli/core/file_exporters.py to keep
                             on-disk output byte-for-byte compatible.
  log_config.py            Logging helpers
  qhist_plugin.py          DB-backed record retrieval for bin/qhist-db

  cli/                     ── SAM-aligned CLI package ──────────────────
    __init__.py            Re-exports the top-level `cli` Click group
    core/                  Shared infrastructure
      context.py             Context: session, machine, dates, group_by,
                               output_format, output_dir, verbose, console
      base.py                BaseCommand (ABC), BaseHistoryCommand,
                               BaseResourceCommand, BaseSyncCommand
      output.py              JSON encoder, output_json(), Exporter ABC,
                               ExporterRegistry, RichTableExporter,
                               JSONStdoutExporter
      file_exporters.py      DatFileExporter / CsvFileExporter /
                               MarkdownFileExporter / JSONFileExporter
                               — wrap legacy exporters.py byte-for-byte
      utils.py               EXIT_SUCCESS=0 / EXIT_NOT_FOUND=1 /
                               EXIT_ERROR=2 / EXIT_KEYBOARD_INTERRUPT=130;
                               parse_date Click callback
    history/                One Command class per history subcommand
      commands.py             JobsPerUserCommand, JobsPerProjectCommand,
                                UniqueProjectsCommand, UniqueUsersCommand,
                                DailySummaryCommand
      builders.py             ORM-row → envelope dict (build_jobs_per_entity,
                                build_unique_*, build_daily_summary)
      display.py              Stub for future bespoke Rich renderers
    resource/               Declarative reports + single execution class
      reports.py              ColumnSpec, ReportConfig, ColumnSpecs factory,
                                RESOURCE_REPORTS (~21 reports),
                                PERIODIC_QUERY_METHODS
      commands.py             ResourceCommand — drives every ReportConfig
                                (multi-machine fan-out + period injection)
      display.py              Stub for future bespoke Rich renderers
    sync/                   Sync subcommand wiring
      __init__.py             Re-exports `sync` from job_history.sync.cli
                                (existing well-structured Click command)
    cmds/                   Process-level Click entry points
      jobhist.py              Top-level `jobhist` (history + resource + sync)
      jobhist_history.py      `jobhist-history` wrapper
      jobhist_resource.py     `jobhist-resource` wrapper
      jobhist_sync.py         `jobhist-sync` wrapper

  database/                ── database management ──────────────────────
    __init__.py            Re-exports all public names
    config.py              JobHistoryConfig — env-var / dotenv loading
    models.py              ORM models: Job, JobCharge, JobRecord,
                             DailySummary, User, Account, Queue,
                             LookupCache, LookupMixin
    session.py             Engine/session factory, PRAGMA tuning, init_db

  _vendor/                 ── vendored third-party code ─────────────────
    pbs-parser-ncar/ncar.py  DerechoRecord (PbsRecord + power metrics)

  sync/                    ── data ingestion ────────────────────────────
    __init__.py            Re-exports SyncBase, SyncPBSLogs, JobImporter,
                             SyncSLURMLogs, MACHINE_SCHEDULERS
    base.py                SyncBase ABC; owns full sync lifecycle:
                             insert, upsert, incremental, recalculate,
                             resummarize. MACHINE_SCHEDULERS,
                             UPDATABLE_JOB_FIELDS. Key helpers:
                             _compute_charges_for_jobs(), _upsert_charges(),
                             _fill_missing_charges(), _recalculate_charges()
    pbs.py                 PBS field parsers, SyncPBSLogs driver.
                             parse_pbs_timestamp() returns naive UTC.
    charging.py            SystemCharging ABC + DerechoCharging, CasperCharging
    summary.py             generate_daily_summary(), get_summarized_dates()
    utils.py               date_range(), parse_date_string(),
                             normalize_datetime_to_naive(), safe_int/float, …
    cli.py                 `jobhist sync` Click command + shared decorators
    slurm.py               SyncSLURMLogs stub (future)

  queries/                 ── analytics ─────────────────────────────────
    __init__.py            Re-exports JobQueries, QueryConfig, builders
    jobs.py                JobQueries — high-level query API
    builders.py            PeriodGrouper, ResourceTypeResolver

  tests/                   ── test suite ────────────────────────────────
    conftest.py            Shared fixtures (in-memory DB, job data)
    fixtures/              PBS log fixtures for integration tests
    test_*.py              280+ tests, run with pytest

bin/
  qhist-db                 qhist-compatible frontend, DB-backed via qhist_plugin
data/
  casper.db                Casper jobs (gitignored)
  derecho.db               Derecho jobs (gitignored)
```

## CLI Architecture

The `jobhist` CLI follows the same architectural patterns as
project_samuel's `src/cli/` (the SAM CLI). The key conventions:

- **One `Context`** (`cli/core/context.py`) carries the SQLAlchemy
  session, target machine, date window, output format, and Rich
  consoles. Built once by the top-level Click group; passed to every
  command class via `@click.pass_obj`.
- **Command classes** (`BaseCommand`, `BaseHistoryCommand`,
  `BaseResourceCommand`) live in `cli/core/base.py`. Each subcommand is
  a subclass whose `execute(**kwargs) -> int` runs the query, builds an
  envelope, and emits via the active exporter. Exit code comes back
  from `execute`; the Click wiring just `sys.exit`s it.
- **Builders** (`cli/history/builders.py`) are pure functions that
  convert raw query rows into a JSON-ready envelope:
  `{kind, machine, start, end, group_by, columns, rows, ...}`.
- **Exporters** (`cli/core/output.py`, `cli/core/file_exporters.py`)
  are a single ABC interface. `ExporterRegistry.resolve("rich" | "json"
  | "dat" | "csv" | "md" | "json-file")` returns the right one. The
  same envelope drives every output format.
- **Exit codes**: `EXIT_SUCCESS=0`, `EXIT_NOT_FOUND=1`,
  `EXIT_ERROR=2`, `EXIT_KEYBOARD_INTERRUPT=130`. Defined in
  `cli/core/utils.py`. Exceptions inside `execute()` are caught by
  `BaseCommand.handle_exception` and reported on stderr (with full
  traceback when `-v` is set).
- **Resource reports** stay declarative — one `ReportConfig` per
  subcommand in `cli/resource/reports.py:RESOURCE_REPORTS`. All ~21
  resource subcommands share a single execution path through
  `ResourceCommand`. Adding a new resource report = appending one
  `ReportConfig` entry (no new class needed).
- **Column metadata** lives at the package root in
  `job_history/columns.py`, *not* under `cli/` — `jobs_search` projects
  rows and `_sort_expression` resolves `ORDER BY` through the same
  registry, so it is query-layer metadata. It is re-exported from
  `job_history` and consumed downstream (SAM renders table headers from
  `COLUMNS`), which makes the keys and headers a public contract.

### Search filters

`jobhist search` and its programmatic twin `JobQueries.jobs_search` share
one filter set with `jobs_count` and `jobs_facets`, applied by
`_apply_jobs_search_filters`. That helper deliberately declares **no
defaults**: adding a filter to `jobs_search` and forgetting `jobs_count`
then raises `TypeError` immediately, instead of silently producing a
paginated UI whose total disagrees with its rows.

Beyond the identity filters (user, project, queue, qos, `exit_status`,
job id) there are:

- `-N/--name-pattern` (repeatable, OR'd) + `-i/--ignore-case` — shell-glob
  matching on the job name, dialect-aware via
  `queries/builders.py:glob_match_clause`.
- `--min-wait-hours` / `--max-wait-hours` — bounds on the fair queue wait
  (`Job.wait_secs`). The CLI takes hours; the API takes `min_/max_wait_secs`.
  Both exclude jobs with no wait measurement (NULL is not zero).
- `--min-nodes/--max-nodes`, `--min-cpus/--max-cpus`,
  `--min-gpus/--max-gpus` — inclusive, NULL-strict. `--min-gpus 1`
  selects GPU jobs, `--max-gpus 0` CPU-only ones.
- `--min-elapsed-hours` / `--max-elapsed-hours` — bounds on walltime
  actually used (`Job.elapsed`). The CLI takes hours; the API takes
  `min_/max_elapsed` in seconds.
- `--min-reqmem-gb` / `--max-reqmem-gb` — bounds on memory *requested* at
  submit (`Job.reqmem`, PBS `Resource_List.mem`), not memory used. The CLI
  takes GB; the API takes `min_/max_reqmem` in bytes (1 GB = 1024³).
- `--min-memory-used-gb` / `--max-memory-used-gb` — bounds on peak memory
  actually *used* (`Job.memory`, PBS `resources_used.mem`). Same GB↔bytes
  convention (API: `min_/max_memory_used`).
- `--min-memory-wasted-gb` / `--max-memory-wasted-gb` — bounds on the
  computed requested−used delta (API: `min_/max_memory_wasted`, bytes).
  May be **negative**: the job used more than it requested, so
  `--max-memory-wasted-gb=-1` selects exactly those over-request jobs
  (use the `=` form for negative values). A NULL in either memory column
  makes the delta NULL and the row drops out under either bound.

All of these hit unindexed columns, so they scan whatever slice the date
window leaves behind — always pass `--start-date`/`--end-date`.

### Dashboard aggregations (API-only)

Three aggregation methods share the exact same filter set (same helper, same
signature-parity test) so what they describe can never drift from the rows
`jobs_search` returns. All are API-only — the `jobhist resource` reports
already serve the terminal case:

- `JobQueries.jobs_facets()` — per-dimension value counts for filter
  dropdowns with live counts. One aggregate scan regardless of how many
  dimensions are requested.
- `JobQueries.jobs_histogram(dimension, …)` — distribution histogram over
  `wait` / `nodes` / `cpus` / `gpus` / `memory` (requested, bytes) /
  `duration` / `memory_used` (bytes) / `memory_wasted` (requested−used
  delta, bytes; a leading `over request` band collects negative deltas).
  Returns the full bucket vector (zeros included) with per-bucket
  `job_count` + `cpu_hours`/`gpu_hours`, a `null_count` for rows whose
  column is NULL (jobs with no `wait_secs`; either-column NULLs for
  `memory_wasted`), and self-describing `min_param`/`max_param` so a
  clicked bar replays as `jobs_search` bounds. One CASE-grouped aggregate
  scan.
  - **The axis is right-sized per machine.** `nodes`/`cpus`/`gpus` are
    truncated to the machine's hardware ceiling
    (`QueryConfig.MACHINE_HIST_CAPS`), so Casper does not spend a third of
    each axis on bands nothing can reach: `nodes` 14→9 bands, `cpus` 14→11,
    `gpus` 11→7. Bands below the overflow are byte-identical across
    machines, so a label means the same thing everywhere; only the top
    band's label differs. A machine with no declared cap — including the
    CLI's `machine="all"` — gets the shared table unchanged. Memory and
    time dimensions are never truncated (both machines populate every
    band). Derecho is absent from the caps *by measurement*: over 11.2M
    jobs its maxima are 2487 nodes / 318,336 cpus / 328 gpus, each inside
    its table's existing overflow band, so a cap there would be an
    identity.
  - `histogram_buckets(dimension, machine=None)` — the same table, without
    running the query. Exported from `job_history`, reads constants only
    (no session, no I/O), returns a fresh list. It is what
    `jobs_histogram` itself uses to pick the axis, so a **filter control**
    built on it offers exactly the bands the chart draws — a band picked
    in the control and the equivalent bar clicked on the chart select the
    same rows by construction rather than by two vocabularies being kept
    in step by hand. SAM's jobs-explorer range sliders are the consumer.
  - `owners_limit=N` appends each bucket's top-N users as
    `{username: {job_count, cpu_hours, gpu_hours}}` — the second level of a
    bin → user → jobs drill-down. Still one aggregate statement (the GROUP
    BY grows the `user_id` FK), but not the same cost: group cardinality
    goes from one row per bucket to buckets × distinct users, measured
    ~1.4× on a one-month derecho window. Every listed owner replays as
    `jobs_count(user=…, min_param=lo, max_param=hi)`. Bucket totals stay
    authoritative — the tail beyond N is `totals − Σ owners`.
  - `owners_sort_by` picks the ranking metric (`hours` default, or
    `cpu_hours`/`gpu_hours`/`job_count`) and therefore *which* N survive.
    **A GPU-hours view must pass `'gpu_hours'`**: ranked by combined hours,
    the top-5 owners of a `wait` or `duration` band cover ~0% of that
    band's GPU hours on derecho, so every bar renders as "Other".
  - Counts are identical with and without `owners_limit`; hour sums agree
    only to float rounding (the owners path folds N partial sums in
    Python). Compare hours with a tolerance.
- `JobQueries.jobs_usage_by(dimension, …)` — per-entity `job_count` +
  `cpu_hours`/`gpu_hours` for a usage pie (`user` is the dashboard case).
  No self-exclusion of any kind: every filter, `account` included, always
  applies (the same security property `_FACET_SCOPE_DIMS` protects).
  `totals` is computed before any `limit` truncation, so an "Other" slice
  is exactly `totals − Σ rows`. `sort_by` takes the same metric vocabulary
  as `owners_sort_by` above and ranks *before* `limit` truncates — pass the
  metric the consumer is actually displaying, or a pure-GPU user falls
  below a combined-hours cut. (Note this is a different vocabulary from
  `jobs_search(sort_by=…)`, which takes `COLUMNS` keys.)

All of them scan every row in the date slice — always pass a bounded
`start`/`end`.

### Adding a new history subcommand

1. **Builder** — add a pure function to `cli/history/builders.py`:
   ```python
   def build_my_report(rows, *, ctx, **opts) -> dict:
       return {
           "kind": "my_report",
           "machine": ctx.machine,
           "start": ctx.start_date,
           "end": ctx.end_date,
           "columns": [
               {"key": "user", "header": "User", "width": 16, "format": "s"},
               {"key": "value", "header": "Value", "width": 0, "format": ".1f"},
           ],
           "rows": rows,
       }
   ```
2. **Command class** — add to `cli/history/commands.py`:
   ```python
   class MyReportCommand(BaseHistoryCommand):
       def execute(self) -> int:
           try:
               rows = self.get_queries().my_query_method(
                   start=self.ctx.start_date, end=self.ctx.end_date,
               )
               envelope = builders.build_my_report(rows, ctx=self.ctx)
               ExporterRegistry.resolve(self.ctx.output_format).emit(
                   envelope, ctx=self.ctx,
               )
               return EXIT_SUCCESS
           except Exception as e:
               return self.handle_exception(e)
   ```
3. **Click wiring** — add a thin subcommand to `cli/cmds/jobhist.py`:
   ```python
   @history.command("my-report")
   @click.pass_obj
   def my_report(jh_ctx: Context):
       code = MyReportCommand(jh_ctx).execute()
       _close_session(jh_ctx)
       sys.exit(code)
   ```

### Adding a new resource report

Append one `ReportConfig` entry to `RESOURCE_REPORTS` in
`cli/resource/reports.py`. The new subcommand is registered
automatically by the declarative loop in `cli/cmds/jobhist.py`.

If the underlying query method needs the `--group-by` value as a
`period` kwarg, add its name to `PERIODIC_QUERY_METHODS`.

## Database Schema

### Core Tables

**jobs** — Job records with FK lookups
- Auto-increment PK (handles scheduler ID wrap-around)
- FKs: `user_id`, `account_id`, `queue_id` → lookup tables
- Hybrid properties `user`, `account`, `queue` — read/write text transparently
- Resource fields: `numcpus`, `numgpus`, `numnodes`, `memory`, `cputype`, `gputype`
- **Naive UTC timestamps**: `submit`, `queued`, `eligible`, `start`, `end` stored as
  timezone-naive UTC datetimes so they round-trip correctly through both PostgreSQL
  (any server timezone) and SQLite without conversion skew
- **Wait time is `Job.wait_secs`**, not `start - submit`: PBS `eligible_time` when
  recorded (it excludes holds, dependencies and `qsub -a` deferral), else `start - eligible`
  for jobs started before 2025-07-28, while PBS still reset `etime` on hold release.
  See `SCHEMA.md` § *Wait time: use `Job.wait_secs`*
- Unique constraint on `(job_id, submit)` prevents duplicates

**users / accounts / queues** — Normalized lookup tables (integer FK joins)

**job_charges** — Materialized charging calculations (1:1 with jobs, enforced by DB trigger)
- Pre-computed: `cpu_hours`, `gpu_hours`, `memory_hours`
- `qos_factor`: QoS multiplier (1.5 premium, 1.0 regular/special, 0.7 economy, 0.0 uncharged)
- `charge_version`: 0 = trigger placeholder awaiting calculation, 1 = real calculated value
- DB trigger `trg_ensure_job_charge` inserts a zero placeholder on every job INSERT,
  guaranteeing the 1:1 invariant at the database level regardless of application code path

**job_records** — Gzip-compressed pickled `PbsRecord` objects (1:1 with jobs)
- Enables `bin/qhist-db` to return original PBS records without re-scanning logs

**daily_summary** — Pre-aggregated by `(date, user_id, account_id, queue_id)`
- NULL FKs = NO_JOBS marker rows for empty days
- Fast historical queries without scanning the full jobs table

### Performance

**SQLite PRAGMA settings** (per-engine, registered in `database/session.py`):
- WAL mode, 64 MB cache, 256 MB memory-mapped I/O, foreign key enforcement

**Composite indexes**: `ix_jobs_user_account`, `ix_jobs_submit_end`, `ix_jobs_{user,account,queue}_submit`, `ix_daily_summary_date`, `ix_daily_summary_user_account`

See [SCHEMA.md](SCHEMA.md) for full schema documentation.

## Sync

### Sync modes

| Mode | Reads logs? | Inserts new? | Updates fields? | Fills missing charges? | Recalculates charges? | Summary? |
|---|---|---|---|---|---|---|
| plain (default) | ✓ | ✓ | — | ✓ existing w/o charge | new only | if fetched > 0 |
| `--incremental` | ✓ | ✓ new only | — | ✓ existing w/o charge | new only | if inserted > 0 |
| `--upsert` | ✓ | ✓ | ✓ all fields | ✓ | ✓ all processed | if fetched > 0 |
| `--recalculate` | — | — | — | ✓ | ✓ all in range | ✓ always |
| `--resummarize` | — | — | — | — | — | ✓ always |

`--upsert`, `--incremental`, `--recalculate`, and `--resummarize` are mutually exclusive.

### CLI

```bash
# Single date
jobhist sync -m derecho -l ./data/pbs_logs/derecho -d 2026-01-29 -v

# Date range
jobhist sync -m casper -l ./data/pbs_logs/casper --start 2026-01-01 --end 2026-01-31

# Last N days (including today)
jobhist sync -m casper -l ./data/pbs_logs/casper --last 3d

# Dry run (parse, don't insert)
jobhist sync -m derecho -l ./data/pbs_logs/derecho -d 2026-01-29 --dry-run -v

# Incremental: insert new records only; re-summarize only when new records found
# Ideal for frequent intra-day cron syncs
jobhist sync -m casper -l ./data/pbs_logs/casper --today --incremental

# Upsert: re-parse and update existing records, recalculate charges + summaries
jobhist sync -m derecho -l ./data/pbs_logs/derecho -d 2026-01-29 --upsert

# Recalculate charges from DB jobs without re-parsing logs
# Use for: historical backfill, charging-rule changes, missing-charges recovery
jobhist sync -m casper -d 2026-03-21 --recalculate
jobhist sync -m casper --start 2021-01-01 --end 2026-03-21 --recalculate

# Recompute daily summaries from current DB state (no log parsing)
jobhist sync -m derecho -d 2026-01-29 --resummarize
jobhist sync -m derecho --start 2026-01-01 --end 2026-01-31 --resummarize

# Explicit scheduler override (scheduler inferred from machine by default)
jobhist sync -m derecho --scheduler pbs -l ./data/pbs_logs/derecho -d 2026-01-29
```

PBS log sync populates `cpu_type` and `gpu_type` from PBS select strings — these fields are unavailable from other sources.

`--scheduler` is inferred from machine name via `MACHINE_SCHEDULERS` in `sync/base.py`; currently both `derecho` and `casper` map to `pbs`. A future SLURM implementation would add a new entry and implement `SyncSLURMLogs.fetch_records()`.

### Python API

```python
from job_history import get_session, init_db
from job_history.sync import SyncPBSLogs

engine = init_db("derecho")      # or check_db("derecho") under a DML-only role
session = get_session("derecho", engine)
syncer = SyncPBSLogs(session, "derecho")

# Normal sync
stats = syncer.sync("./data/pbs_logs/derecho", start_date="2026-01-01", end_date="2026-01-31")

# Incremental — insert new records only, bypasses already-summarized skip
stats = syncer.sync("./data/pbs_logs/derecho", period="2026-01-29", incremental=True)

# Upsert — update existing records with re-parsed values + recalculate charges
stats = syncer.sync("./data/pbs_logs/derecho", period="2026-01-29", upsert=True)

# Recalculate — recompute charges from DB jobs, no log dir needed
stats = syncer.sync(None, start_date="2026-01-01", end_date="2026-01-31", recalculate=True)

# Resummarize — recompute daily_summary from current DB state, no log dir needed
stats = syncer.sync(None, start_date="2026-01-01", end_date="2026-01-31", resummarize_only=True)

# stats keys: fetched, inserted, updated, recalculated, errors,
#             days_summarized, days_failed, failed_days, days_skipped, skipped_days
```

### Sync pipeline (per day)

**Plain sync (insert-only, default):**
1. Parse scheduler log → stream record objects (`DerechoRecord`/`PbsRecord`)
2. Resolve FKs (get-or-create user/account/queue via `LookupCache`)
3. Deduplicate by `(job_id, submit)`; split into new vs existing records
4. Bulk-insert new jobs (`ON CONFLICT DO NOTHING`)
5. Calculate and upsert charges for new jobs (`_upsert_charges`)
6. For any existing records encountered that lack charges, fill them (`_fill_missing_charges`)
7. Compress-pickle raw record into `job_records`
8. Generate `daily_summary` aggregation if any jobs were fetched

**Incremental (`--incremental`):** same as plain but step 8 only runs if new records were inserted. Bypasses the already-summarized day skip so frequent intra-day syncs are safe.

**Upsert (`--upsert`):** existing records are passed to `_update_batch()` which bulk-updates `UPDATABLE_JOB_FIELDS`, deletes+reinserts `job_charges` (recalculated from fresh field values), and replaces `job_records`. Bypasses already-summarized skip. Summaries always regenerated.

**Recalculate (`--recalculate`):** skips all log I/O. Queries `jobs` by Mountain-Time day boundaries, computes charges via `_compute_charges_for_jobs()`, upserts results, regenerates `daily_summary`. No job fields modified. Processes in configurable batches for memory efficiency.

**Resummarize (`--resummarize`):** skips all log I/O; only step 8 runs (always replace=True).

## Charging Rules

Computed at import time by `sync/charging.py`, stored in `job_charges`.

**Derecho:**
- Exclusive-node queues: whole nodes of the requested type, from the select
  string. A CPU node is 128 cores; a GPU node (a chunk with `ngpus > 0`) is
  64 cores + 4 GPUs.
- Dev queues (`cpudev`, `gpudev`): actual resources (`numcpus` / `numgpus`)
- Memory: `memory_gb × elapsed_hours`

**Casper:**
- CPU: `numcpus × elapsed_hours`
- GPU: `numgpus × elapsed_hours`
- Memory: `memory_gb × elapsed_hours`

## Query API

```python
from datetime import date, timedelta
from job_history import get_session, JobQueries

session = get_session("derecho")
queries = JobQueries(session, "derecho")

end = date.today()
start = end - timedelta(days=30)

# Usage by group (user / account / queue)
cpu_by_user = queries.usage_by_group('cpu', 'user', start, end)
# [{'label': username, 'usage_hours': float, 'job_count': int}, ...]

# Job size / wait distributions
job_sizes = queries.job_sizes_by_resource('cpu', 'node', start, end)
job_waits = queries.job_waits_by_resource('gpu', 'gpu', start, end)

# Duration histograms, usage history time series
durations = queries.job_durations('gpu', start, end, period='month')
history   = queries.usage_history(start, end, period='quarter')

# Daily summary
rows = queries.daily_summary_report(start=start, end=end)
# [{'date', 'user', 'account', 'queue', 'job_count', 'cpu_hours', 'gpu_hours', 'memory_hours'}, ...]

session.close()
```

Key methods: `usage_by_group`, `job_sizes_by_resource`, `job_waits_by_resource`, `job_durations`, `job_memory_per_rank`, `usage_history`, `daily_summary_report`, `jobs_by_entity_period`, `unique_users_by_period`, `unique_projects_by_period`.

See `queries/jobs.py` for complete API.

### Period helpers (`queries/builders.py`)

```python
from job_history.queries.builders import PeriodGrouper, ResourceTypeResolver

# Day / month / quarter / year grouping for SQLAlchemy queries
func = PeriodGrouper.get_period_func('quarter', Job.end)

# Aggregate monthly→quarterly in Python
quarterly = PeriodGrouper.aggregate_quarters(monthly_rows, 'job_count')

# Resolve 'cpu'/'gpu'/'all' to queue names + charge field
queues, hours_field = ResourceTypeResolver.resolve('gpu', 'derecho', JobCharge)
```

## History and Resource Reports (CLI)

```bash
# History subcommands (default --format rich → Rich table to stdout)
jobhist history -m derecho --start-date 2026-01-01 --end-date 2026-01-31 \
    [daily-summary | jobs-per-user | jobs-per-project | unique-users | unique-projects]

# Resource subcommands (default --format dat → writes file to --output-dir)
jobhist resource -m derecho --start-date 2026-01-01 --end-date 2026-01-31 \
    [cpu-job-sizes | gpu-job-sizes | job-sizes
     cpu-job-waits | gpu-job-waits | job-waits | memory-job-waits
     cpu-job-durations | gpu-job-durations
     cpu-job-memory-per-rank | gpu-job-memory-per-rank
     pie-user-cpu | pie-user-gpu | pie-proj-cpu | pie-proj-gpu
     pie-group-cpu | pie-group-gpu | usage-history | memory-job-sizes]
```

### Output formats — `--format` (top-level)

`--format` is a **top-level** flag on `jobhist` (applies to history
*and* resource). One unified exporter set drives every format:

| `--format` | Destination | Default for |
|---|---|---|
| `rich` | Rich table on stdout | history |
| `json` | JSON envelope on stdout (machine-readable, `kind=…`) | — |
| `dat`  | Fixed-width `.dat` file in `--output-dir` (byte-for-byte same as pre-refactor) | resource |
| `csv`  | CSV file in `--output-dir` | — |
| `md`   | Markdown table file in `--output-dir` | — |
| `json-file` | JSON file in `--output-dir` (parallel to legacy file-based JSON) | — |

```bash
# Machine-readable history output
jobhist --format json history --start-date 2026-01-01 --end-date 2026-01-31 jobs-per-user | jq

# Resource report as a Rich table on stdout (instead of writing a .dat)
jobhist --format rich resource --start-date 2026-01-01 --end-date 2026-01-31 pie-user-cpu

# Resource report as JSON to stdout
jobhist --format json resource --start-date 2026-01-01 --end-date 2026-01-31 pie-user-cpu | jq '.kind, .rows | length'
```

JSON envelope conventions (matches project_samuel's CLI):
- `date` / `datetime` → ISO 8601 strings
- `Decimal` → `float`
- `set` → sorted list
- Top-level `kind` field identifies the envelope shape
  (`jobs_per_user`, `daily_summary`, `pie_user_cpu`, …)
- `indent=2`, `sort_keys=False`

### Exit codes

| Code | Meaning |
|------|---------|
| `0`   | Success |
| `1`   | Not found (e.g. empty result window where expected) |
| `2`   | Caught exception or validation failure (full traceback with `-v`); `sync` also uses it for an unreachable database or a schema that needs `--init-db` |
| `130` | Keyboard interrupt (Ctrl-C) |

## Convenience Wrappers

Thin entry points for selective deployment (e.g., restrict sync to admins):

| Command | Equivalent |
|---------|-----------|
| `jobhist-sync` | `jobhist sync` |
| `jobhist-history` | `jobhist history` |
| `jobhist-resource` | `jobhist resource` |

Implementation: each wrapper lives in `job_history/cli/cmds/jobhist_<x>.py`
and re-enters the full `cli` group with the matching subcommand prepended
to `argv` — so `--format`/`--verbose` remain available exactly as on the
unified `jobhist` binary.

## `bin/qhist-db` Frontend

Drop-in replacement for `qhist` that replaces day-by-day PBS log scanning with a single memory-bounded SQLAlchemy streaming query. Transparent fallback to log scanning when no DB exists.

```bash
export QHIST_MACHINE=derecho   # enables DB mode
bin/qhist-db -p 20260115             # tabular, single day
bin/qhist-db -p 20260101-20260131    # date range
bin/qhist-db -p 20260115 -u jsmith   # user filter (SQL phase)
bin/qhist-db -p 20260115 -H dec0001  # host filter (Python phase, post-decompression)
```

Two-phase filtering: SQL-translatable fields (date, job ID, user, account, queue, jobname, exit status) are pushed into WHERE clauses; everything else (host, intra-day time, numeric operators) is applied in Python after decompressing the stored `PbsRecord`.

Key files: `job_history/database/session.py` — `db_available()`; `job_history/qhist_plugin.py` — `db_get_records()` generator.

## Requirements

- Python 3.10+
- SQLAlchemy, click, rich, python-dotenv, pbsparse
- PostgreSQL extras: `pip install 'job_history[postgres]'`

## License

Internal NCAR tool.
