"""Unit tests for export/export_gold.py (no network: the HTTP calls are faked)."""

import csv
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "export"))
import export_gold  # noqa: E402


class FakeDatabricks(export_gold.Databricks):
    """Replays prepared API answers instead of calling Databricks."""

    def __init__(self, answers):
        self.answers = list(answers)
        self.calls = []

    def _call(self, method, path, **kw):
        self.calls.append((method, path))
        return self.answers.pop(0)


def test_query_waits_and_follows_chunks(monkeypatch):
    monkeypatch.setattr(export_gold.time, "sleep", lambda s: None)
    db = FakeDatabricks([
        {"statement_id": "s1", "status": {"state": "PENDING"}},
        {"statement_id": "s1", "status": {"state": "SUCCEEDED"},
         "manifest": {"schema": {"columns": [{"name": "a"}, {"name": "b"}]}},
         "result": {"data_array": [["1", "x"]], "next_chunk_internal_link": "/chunk/1"}},
        {"data_array": [["2", None]]},
    ])
    columns, rows = db.query("wh", "SELECT 1")
    assert columns == ["a", "b"]
    assert rows == [["1", "x"], ["2", None]]
    assert db.calls[-1] == ("GET", "/chunk/1")


def test_query_raises_on_failure():
    db = FakeDatabricks([{"statement_id": "s1", "status": {"state": "FAILED", "error": "x"}}])
    try:
        db.query("wh", "SELECT 1")
    except RuntimeError as e:
        assert "SQL failed" in str(e)
    else:
        raise AssertionError("expected RuntimeError")


def test_write_csv_turns_null_into_empty(tmp_path):
    path = tmp_path / "out.csv"
    export_gold.write_csv(path, ["a", "b"], [["1", None]])
    with open(path, newline="") as f:
        assert list(csv.reader(f)) == [["a", "b"], ["1", ""]]
