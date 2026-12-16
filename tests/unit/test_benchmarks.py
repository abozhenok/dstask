"""Test the benchmarking contract without asserting machine-specific timings."""

import json
import sys
from pathlib import Path
from statistics import median

import pytest

pytest.importorskip("pandas")
pytest.importorskip("pyarrow")

from benchmarks import frames


def test_report(monkeypatch, tmp_path, capsys):
    output = tmp_path / "results.json"
    monkeypatch.setattr(
        sys, "argv", ["frames", "--rows", "4", "--trials", "3", "--output", str(output)]
    )
    frames.main()
    report = json.loads(output.read_text())
    assert "Encode µs" in capsys.readouterr().out
    assert {row["format"] for row in report["results"]} == {
        "JSON",
        "MessagePack",
        "dstask Arrow IPC",
    }
    for row in report["results"]:
        assert row["rows"] == 4 and row["bytes"] > 0
        for op in ("encode", "decode"):
            samples = row[op + "_samples_us"]
            assert len(samples) == 3 and row[op + "_us"] == median(samples)


def test_published_tables_match_recorded_measurements(capsys):
    root = Path(__file__).resolve().parents[2]
    report = json.loads((root / "benchmarks/results.json").read_text(encoding="utf-8"))
    for row in report["results"]:
        for action in ("encode", "decode"):
            samples = row[action + "_samples_us"]
            assert len(samples) == report["trials"]
            assert row[action + "_us"] == median(samples)

    frames.render(report)
    table = capsys.readouterr().out
    for path in ("README.md", "benchmarks/README.md"):
        assert table in (root / path).read_text(encoding="utf-8"), path


def test_invalid_roundtrip(monkeypatch):
    monkeypatch.setitem(
        frames.FORMATS, "broken", (lambda frame: b"", lambda data: frames.orders(1))
    )
    with pytest.raises(AssertionError):
        frames.measure(frames.orders(2), "broken", 1, False)
