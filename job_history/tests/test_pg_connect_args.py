"""JobHistoryConfig.pg_connect_args: a bounded connect and keepalives on every Postgres engine."""
from job_history.database.config import JobHistoryConfig


def test_connect_is_bounded_with_keepalives(monkeypatch):
    monkeypatch.setattr(JobHistoryConfig, "PG_CONNECT_TIMEOUT", 7)
    monkeypatch.setattr(JobHistoryConfig, "PG_REQUIRE_SSL", False)
    args = JobHistoryConfig.pg_connect_args()
    assert args["connect_timeout"] == 7
    assert args["keepalives"] == 1 and args["keepalives_count"] == 3
    assert "sslmode" not in args
    assert "target_session_attrs" not in args       # the CLI may read from a replica


def test_ssl_rides_along(monkeypatch):
    monkeypatch.setattr(JobHistoryConfig, "PG_REQUIRE_SSL", True)
    assert JobHistoryConfig.pg_connect_args()["sslmode"] == "require"
