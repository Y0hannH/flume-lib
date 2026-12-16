"""`name` est obligatoire : c'est la clé du watermark, de `log_runs` et du verrou."""

import pytest
from fakes import FakeResponse

from flume_lib import ConfigError, run_source, validate_config
from flume_lib._delta import query_table


def config(table, **extra):
    return {
        "base_url": f"https://api.test/{table}",
        "target_schema": "bronze",
        "target_table": table,
        "incremental": {"enabled": True, "field": "ts", "param_name": "since"},
        **extra,
    }


@pytest.fixture
def requested(monkeypatch):
    urls = []

    class Session:
        def __init__(self):
            self.headers = {}

        def close(self):
            pass

        def request(self, method, url, **kwargs):
            urls.append(url)
            return FakeResponse([{"id": 1, "ts": "2026-12-10"}])

    monkeypatch.setattr("flume_lib.http_.requests.Session", Session)
    return urls


@pytest.mark.parametrize("name", [None, "", "   ", 5, ["a"], True])
def test_a_name_that_is_not_a_non_empty_string_is_refused(name):
    with pytest.raises(ConfigError, match="'name' required, a non-empty string"):
        validate_config(config("clients", name=name))


def test_a_missing_name_is_refused():
    with pytest.raises(ConfigError, match="'name' required"):
        validate_config(config("clients"))


def test_unnamed_incremental_sources_cannot_share_a_watermark(tmp_path, requested):
    """Jusqu'en 0.23 les deux passaient : la seconde partait du watermark de la
    première et ne chargeait rien, en `success`."""
    results = [
        run_source(config(table), lakehouse_tables_path=str(tmp_path))
        for table in ("clients", "invoices")
    ]

    assert [r.status for r in results] == ["failed", "failed"]
    assert all(r.error_message.startswith("ConfigError: config: 'name'") for r in results)
    assert requested == []
    assert not (tmp_path / "bronze").exists()
    assert not (tmp_path / "flume" / "watermark").exists()


def test_a_refused_unnamed_source_is_still_logged(tmp_path, requested):
    result = run_source(config("clients"), lakehouse_tables_path=str(tmp_path))

    rows = query_table(f"{tmp_path}/flume/log_runs", "select source_name, status from t")
    assert rows == [{"source_name": "<sans_nom>", "status": "failed"}]
    assert result.source_name == "<sans_nom>"


def test_named_sources_keep_their_own_watermark(tmp_path, requested):
    for table in ("clients", "invoices"):
        result = run_source(config(table, name=table), lakehouse_tables_path=str(tmp_path))
        assert (result.status, result.rows_loaded, result.watermark_before) == ("success", 1, None)
