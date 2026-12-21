from __future__ import annotations

import json
import tempfile
from argparse import Namespace
from contextlib import closing
from pathlib import Path

import pytest

from amos import Amos
from benchmarks import check_recall
from benchmarks.benchmark_amos import _benchmark, _markdown, main


def test_current_benchmark_covers_reasoning_and_complete_storage_footprint(tmp_path):
    result = _benchmark(
        Namespace(
            atoms=24,
            retrievals=2,
            exact_lookups=2,
            reasoning_frames=1,
            max_items=8,
            frame_tokens=1600,
            page_tokens=1800,
            db=str(tmp_path / "benchmark.sqlite3"),
            keep_db=True,
            run_policy=False,
        )
    )

    assert result["schema_version"] == 3
    assert result["parameters"]["retrievals"] == 2
    metrics = result["results"]
    assert metrics["semantic_facet_atoms"] == 24
    assert metrics["graph_relation_atoms"] == 6
    assert metrics["exact_lookup_found"] == 2
    assert metrics["batch_atom_count"] == 16
    assert metrics["batch_first_writer_admissions"] == 1
    assert metrics["batch_repeat_writer_admissions"] == 0
    assert metrics["retrieve_cold_count"] == metrics["retrieve_warm_count"] == 2
    assert metrics["retrieve_cold_latency_ms_p50"] > 0
    assert metrics["retrieve_warm_latency_ms_p50"] > 0
    assert metrics["governance_candidate_atoms"] == 2
    assert metrics["deliberation_avg_items"] >= 1
    assert metrics["deliberation_latency_ms_p95"] < 1000
    assert metrics["provenance_analysis_latency_ms_p95"] < 1000
    assert metrics["reasoning_frame_avg_page_descriptors"] >= 1
    assert metrics["reasoning_page_loads"] == 1
    assert metrics["verify_journal_status"] == metrics["verify_replay_status"] == "ok"
    assert metrics["sqlite_footprint_bytes"] == (
        metrics["db_size_bytes"]
        + metrics["wal_size_bytes"]
        + metrics["shm_size_bytes"]
    )

    markdown = _markdown(result)
    assert "Cold packet latency p50 / p95" in markdown
    assert "Demand-page loads" in markdown
    assert "Deliberation latency p50 / p95" in markdown
    assert "Provenance-analysis latency p50 / p95" in markdown
    assert "Replay verification |" in markdown
    assert "Journal verification |" in markdown
    assert "Writer admissions for first batch / all repeats | 1 / 0" in markdown
    assert result["parameters"]["db"] in markdown


SMALL_RUN = ["--atoms", "1", "--retrievals", "3", "--exact-lookups", "1", "--reasoning-frames", "1"]


@pytest.mark.parametrize("keep", [False, True])
def test_temporary_database_lifetime_and_actual_packet_hits(keep, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    assert main(SMALL_RUN + (["--keep-db"] if keep else [])) == 0
    result = json.loads(capsys.readouterr().out)
    path = Path(result["parameters"]["db"])
    assert result["parameters"]["db_retained"] is keep
    assert path.exists() is keep
    assert result["results"]["retrieve_cold_count"] == 1
    assert result["results"]["retrieve_warm_count"] == 5
    if keep:
        with closing(Amos(path)) as reopened:
            assert reopened.store.graph_version() == result["results"]["graph_version"]
            assert reopened.verify_integrity()["replay"]["status"] == "ok"


@pytest.mark.parametrize("check", ["verify_journal_chain", "verify_replay"])
def test_failed_verification_reports_metrics_but_fails_command(check, monkeypatch, capsys):
    monkeypatch.setattr(Amos, check, lambda self: {"status": "failed"})
    assert main(SMALL_RUN) == 1
    metrics = json.loads(capsys.readouterr().out)["results"]
    assert "failed" in (metrics["verify_journal_status"], metrics["verify_replay_status"])


def test_recall_comparison_requires_a_real_baseline(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["check_recall.py", str(tmp_path)])
    with pytest.raises(SystemExit) as error:
        check_recall.main()
    assert error.value.code == 2
    assert "src/amos/__init__.py" in capsys.readouterr().err
