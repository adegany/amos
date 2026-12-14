from copy import deepcopy

from benchmarks.check_load import compare


def test_gate_rejects_missed_class_lost_receipt_or_unqualified_baseline():
    baseline = {
        "parameters": dict(
            atoms=80,
            words=64,
            clients=4,
            mix="exact,capture",
            stress=False,
            calls=4000,
            rate=1,
        ),
        "milliseconds_including_failures": {
            name: dict(n=2000, p95=40, p99=80) for name in ["exact", "capture"]
        },
        "failures": {},
        "maintenance_errors": 0,
        "invalid_commits": 0,
        "commit_checks": 2000,
        "missing_receipts": 0,
        "journal": "ok",
        "replay": "ok",
        "elapsed_s": 4000,
        "successful_per_s": 1,
        "max_uncollected": 1,
        "latent_tokens": 300,
    }
    candidate = deepcopy(baseline)
    candidate["parameters"].update(calls=40000, rate=10)
    candidate["successful_per_s"] = 10
    candidate["commit_checks"] = 20000
    for row in candidate["milliseconds_including_failures"].values():
        row.update(n=20000, p95=4)
    result = compare(baseline, candidate)
    assert result["pair_passed"] and result["p95_speedup"]["capture"] == 10
    shifted_mix = deepcopy(candidate)
    shifted_mix["milliseconds_including_failures"]["capture"]["n"] -= 1
    shifted_mix["milliseconds_including_failures"]["exact"]["n"] += 1
    shifted_mix["commit_checks"] -= 1
    assert "candidate incorrect observations per class" in compare(baseline, shifted_mix)["issues"]
    unverified = {k: v for k, v in candidate.items() if k != "commit_checks"}
    assert "candidate incomplete write verification" in compare(baseline, unverified)["issues"]
    overloaded = compare(dict(baseline, successful_per_s=0.5), candidate)
    assert not overloaded["pair_passed"]
    assert overloaded["p95_speedup"] is None and overloaded["rate_ratio"] is None
    missing = dict(candidate, commit_checks=19999)
    assert "candidate incomplete write verification" in compare(baseline, missing)["issues"]
    shifted = dict(candidate, seed_lifecycle={"active": 60, "archived": 20})
    assert "candidate active fixture changed" in compare(baseline, shifted)["issues"]
    shifted["parameters"] = dict(candidate["parameters"], hot_limit=1024)
    assert "unmatched hot_limit" in compare(baseline, shifted)["issues"]
    candidate["milliseconds_including_failures"]["capture"]["p95"] = 4.01
    candidate["missing_receipts"] = 1
    baseline["successful_per_s"] = 0
    report = compare(baseline, candidate)
    assert not report["pair_passed"] and report["rate_ratio"] is None
    assert "capture p95 missed 10x" in report["issues"]
    assert "candidate missing or invalid receipts" in report["issues"]
