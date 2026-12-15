from copy import deepcopy

from benchmarks.check_load import compare, maintenance_problems


def test_legacy_lag_and_post_policy_skip_or_archive_are_not_passes():
    trial = {
        "parameters": dict(atoms=80, stress=False, post_policy_seconds=110),
        "samples": [dict(active=80, latent=300, input_age_s=31)],
        "post_policy": {"caught_up": True, "worker": "skipped",
                        "after": {"active": 80, "latent": 300, "pending": 0}},
    }
    assert "live maintenance lag over 30 seconds" in maintenance_problems(trial)
    trial["samples"][0]["input_age_s"] = 10
    assert maintenance_problems(trial)
    trial["post_policy"]["worker"] = "completed"
    assert not maintenance_problems(trial)
    trial["post_policy"]["after"]["active"] = 0
    assert maintenance_problems(trial)
    trial["parameters"]["history_probe"] = True
    assert "history collection is diagnostic only" in maintenance_problems(trial)


def test_gate_rejects_missed_class_lost_receipt_or_unqualified_baseline():
    baseline = {
        "parameters": dict(
            atoms=80,
            words=64,
            clients=4,
            mix="exact,capture",
            stress=False,
            sample_seconds=5, settle_seconds=30, post_policy_seconds=120,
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
        "seed_lifecycle": {"active": 80},
        "model": {"pending_term_changes": 0},
        "samples": [
            dict(active=80, latent=300, pending=10, input_age_s=5, published=n,
                 revision=n + 100, compacted=n - 10, queues={"journal": {}}, eligible_age_s=5)
            for n in range(800)
        ],
        "automatic_settle": {"caught_up": True, "seconds": 4,
                             "after": {"active": 80, "latent": 300, "pending": 0}},
        "post_policy": {"caught_up": True, "worker": "completed",
                        "after": {"active": 80, "latent": 300, "pending": 0}},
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
    for missing in ("samples", "post_policy", "automatic_settle", "model", "seed_lifecycle"):
        legacy = {k: v for k, v in baseline.items() if k != missing}
        report = compare(legacy, candidate)
        assert not report["pair_passed"] and report["rate_ratio"] is None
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
    for field, value in (
        ("initial_operations", 1024), ("append_operations", True), ("completed_work", 1024),
    ):
        changed = dict(candidate, parameters=dict(candidate["parameters"], **{field: value}))
        assert f"unmatched {field}" in compare(baseline, changed)["issues"]
    candidate["milliseconds_including_failures"]["capture"]["p95"] = 4.01
    candidate["missing_receipts"] = 1
    baseline["successful_per_s"] = 0
    report = compare(baseline, candidate)
    assert not report["pair_passed"] and report["rate_ratio"] is None
    assert "capture p95 missed 10x" in report["issues"]
    assert "candidate missing or invalid receipts" in report["issues"]


def test_live_maintenance_must_progress_before_automatic_settle():
    trial = {
        "parameters": dict(atoms=80, continuous_maintenance=True, settle_seconds=30, stress=True),
        "samples": [
            dict(active=80, latent=300, pending=10, input_age_s=5, published=n,
                 revision=n+100, compacted=n-10, queues={"journal": {}}, eligible_age_s=5)
            for n in (200, 500, 1200)
        ],
        "automatic_settle": dict(caught_up=True, seconds=10),
    }
    assert not maintenance_problems(trial)
    for key, value in [
        ("latent", 0), ("active", 79), ("missing", 1), ("input_age_s", 31),
        ("input_age_s", None), ("eligible_age_s", 35),
    ]:
        failed = deepcopy(trial)
        failed["samples"][1][key] = value
        assert maintenance_problems(failed)
    assert maintenance_problems(dict(trial, stopped=["overloaded"]))
    assert maintenance_problems(dict(trial, continuous={"journal": {"errors": 1}}))
    assert maintenance_problems(dict(trial, manual_drain={"after": {}}))
    assert maintenance_problems(dict(trial, automatic_settle={"caught_up": False}))
    for key in ("compacted", "published"):
        failed = deepcopy(trial)
        for row in failed["samples"]:
            row[key] = 0
        assert maintenance_problems(failed)
