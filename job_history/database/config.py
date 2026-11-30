"""Configuration for job_history database connections.

All env-var reading is centralised here.  Call load_dotenv() at import time
so the class attrs below pick up values from a .env file if present.

Supported backends:
  sqlite   (default) — per-machine .db files in SQLITE_DATA_DIR
  postgres           — per-machine databases on a shared PostgreSQL server

Quickstart:
  Copy .env.example → .env and set JOB_HISTORY_DB_BACKEND plus the appropriate vars.
"""

import os
from pathlib import Path

from dotenv import find_dotenv, load_dotenv
from sqlalchemy.engine import URL

# Load .env on import.  Calling this multiple times is harmless.
load_dotenv(find_dotenv())

# Default SQLite data directory (relative to project root)
_DEFAULT_DATA_DIR = Path(__file__).parent.parent.parent / "data"


class JobHistoryConfig:
    # ------------------------------------------------------------ Backend
    # "sqlite" or "postgres"
    DB_BACKEND = os.getenv("JOB_HISTORY_DB_BACKEND", "sqlite").lower()

    # ------------------------------------------------------------ SQLite
    SQLITE_DATA_DIR = Path(os.getenv("JOB_HISTORY_DATA_DIR", _DEFAULT_DATA_DIR))

    # ---------------------------------------------------------- PostgreSQL
    PG_HOST = os.getenv("JOB_HISTORY_PG_HOST", "localhost")
    PG_PORT = int(os.getenv("JOB_HISTORY_PG_PORT", "5432"))
    PG_USER = os.getenv("JOB_HISTORY_PG_USER", "postgres")
    PG_PASSWORD = os.getenv("JOB_HISTORY_PG_PASSWORD", "")
    PG_REQUIRE_SSL = os.getenv("JOB_HISTORY_PG_REQUIRE_SSL", "false").lower() in ("true", "1", "yes")
    # Seconds to connect before failing; 0 waits forever (the OS SYN timeout).
    PG_CONNECT_TIMEOUT = int(os.getenv("JOB_HISTORY_PG_CONNECT_TIMEOUT", "10"))

    # Per-query work_mem ceiling for the spill-prone raw analytic aggregates
    # (jobs_histogram and the jobs-scan fallbacks of jobs_usage_by /
    # jobs_timeseries), applied as a transaction-scoped SET LOCAL on PostgreSQL
    # only.  work_mem is USERSET, so this needs no elevated privilege.  Blank
    # disables the override and keeps the server default.  Must match the
    # size grammar `\d+(kB|MB|GB)`.  See JobQueries._apply_query_work_mem.
    PG_WORK_MEM = os.getenv("JOB_HISTORY_PG_WORK_MEM", "1GB")

    # ------------------------------------------------- Per-machine DB names
    @classmethod
    def pg_db_name(cls, machine: str) -> str:
        """Return the PostgreSQL database name for *machine*.

        Defaults to ``{machine}_jobs`` (e.g. ``derecho_jobs``).
        Override per-machine via ``JOB_HISTORY_PG_{MACHINE}_DB`` environment variable.
        """
        env_var = f"JOB_HISTORY_PG_{machine.upper()}_DB"
        return os.getenv(env_var, f"{machine}_jobs")

    @classmethod
    def pg_url(cls, database: str) -> URL:
        """PostgreSQL URL for *database*; URL.create quotes any password character."""
        return URL.create(
            "postgresql+psycopg2",
            username=cls.PG_USER,
            password=cls.PG_PASSWORD,
            host=cls.PG_HOST,
            port=cls.PG_PORT,
            database=database,
        )

    @classmethod
    def pg_connect_args(cls) -> dict:
        """A bounded connect plus TCP keepalives, so a vanished server fails instead of hanging.

        Matches SAM's ``sam.session.connect_args``, minus ``target_session_attrs``: the jobhist
        CLI may read from a replica. A primary that is up but stalled (2026-11-30) still hangs a
        query; jobhist-sync's process time limit in ncar-hpc-deploy bounds that.
        """
        args = {
            "connect_timeout": cls.PG_CONNECT_TIMEOUT,
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 10,
            "keepalives_count": 3,
        }
        if cls.PG_REQUIRE_SSL:
            args["sslmode"] = "require"
        return args

    # --------------------------------------------------- Site timezone
    # Used to determine day boundaries for daily_summary generation and
    # for --recalculate date-range queries.  Must be a valid IANA timezone
    # name (e.g. "America/Denver", "America/New_York", "UTC").
    SITE_TIMEZONE = os.getenv("JOB_HISTORY_SITE_TIMEZONE", "America/Denver")

    # ------------------------------------------------------------ Validate
    @classmethod
    def validate_postgres(cls):
        """Fail fast at startup if postgres backend is selected but credentials missing."""
        required = {
            "JOB_HISTORY_PG_HOST": cls.PG_HOST,
            "JOB_HISTORY_PG_USER": cls.PG_USER,
            "JOB_HISTORY_PG_PASSWORD": cls.PG_PASSWORD,
        }
        missing = [k for k, v in required.items() if not v]
        if missing:
            raise EnvironmentError(
                "Missing required environment variables for postgres backend:\n"
                + "".join(f"  {k}\n" for k in missing)
                + "\nSee .env.example for a template."
            )
