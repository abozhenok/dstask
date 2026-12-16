"""Test the benchmarking contract without asserting machine-specific timings."""

import json
import sys
from pathlib import Path
from statistics import median

import pytest

pytest.importorskip("pandas")
pytest.importorskip("pyarrow")

from benchmarks import codec, frames


def test_codec_milliseconds_per_call(monkeypatch, capsys):
    monkeypatch.setattr(codec, "repeat", lambda *args, **kwargs: [0.005] * 5)
    codec.measure(codec.Codec, "integer", 42, 10)
    assert capsys.readouterr().out.split()[-2:] == ["0.500000", "0.500000"]


def test_report(monkeypatch, tmp_path, capsys):
    output = tmp_path / "results.json"
    # The median trial takes 25 ms for 100 calls, or 0.250 ms per call.
    monkeypatch.setattr(frames, "repeat", lambda *args, **kwargs: [0.01, 0.04, 0.025])
    monkeypatch.setattr(
        sys, "argv", ["frames", "--rows", "4", "--trials", "3", "--output", str(output)]
    )
    frames.main()
    report = json.loads(output.read_text())
    table = capsys.readouterr().out
    assert "Encode ms | Decode ms" in table
    assert table.count("| 0.250 | 0.250 |") == 3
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


@pytest.mark.parametrize("filename", ["results.json", "transfers.json"])
def test_published_tables_match_recorded_measurements(capsys, filename):
    root = Path(__file__).resolve().parents[2]
    report = json.loads((root / "benchmarks" / filename).read_text(encoding="utf-8"))
    for row in report["results"]:
        for action in ("encode", "decode"):
            samples = row[action + "_samples_us"]
            assert len(samples) == report["trials"]
            assert row[action + "_us"] == median(samples)

    frames.render(report)
    table = capsys.readouterr().out
    assert table in (root / "benchmarks/README.md").read_text(encoding="utf-8")
    if filename == "transfers.json":
        report["results"] = [
            row for row in report["results"] if row["rows"] == 1_000_000
        ]
        assert len(report["results"]) == len(frames.TRANSFERS)
        frames.render(report)
        table = capsys.readouterr().out
    assert table in (root / "README.md").read_text(encoding="utf-8")


def test_invalid_roundtrip(monkeypatch):
    monkeypatch.setitem(
        frames.FORMATS, "broken", (lambda frame: b"", lambda data: frames.orders(1))
    )
    with pytest.raises(AssertionError):
        frames.measure(frames.orders(2), "broken", 1, False)
