"""FsScanConfig.pg_connect_args: a bounded connect and keepalives on every Postgres engine."""
from fs_scans.core.config import FsScanConfig
from job_history.database.config import JobHistoryConfig


def test_connect_is_bounded_with_keepalives(monkeypatch):
    monkeypatch.setattr(FsScanConfig, "PG_CONNECT_TIMEOUT", 7)
    monkeypatch.setattr(FsScanConfig, "PG_REQUIRE_SSL", False)
    args = FsScanConfig.pg_connect_args()
    assert args["connect_timeout"] == 7
    assert args["keepalives"] == 1 and args["keepalives_count"] == 3
    assert "sslmode" not in args


def test_ssl_rides_along(monkeypatch):
    monkeypatch.setattr(FsScanConfig, "PG_REQUIRE_SSL", True)
    assert FsScanConfig.pg_connect_args()["sslmode"] == "require"


def test_the_keepalives_match_job_history():
    keys = ("keepalives", "keepalives_idle", "keepalives_interval", "keepalives_count")
    ours, theirs = FsScanConfig.pg_connect_args(), JobHistoryConfig.pg_connect_args()
    assert {k: ours[k] for k in keys} == {k: theirs[k] for k in keys}
