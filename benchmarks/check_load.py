"""Check one pair of project_load trials. Passing a pair never authorizes rollout."""

from __future__ import annotations

import argparse
import json
from collections import Counter
from pathlib import Path

if __package__:
    from .write_workload import MIX
else:
    from write_workload import MIX


def maintenance_problems(trial):
    """Check progress during requests separately from automatic settling."""
    problems = []
    spec = trial["parameters"]
    if trial.get("stopped"):
        problems.append("stopped before completion")
    if any(w["errors"] for w in trial.get("continuous", {}).values()):
        problems.append("continuous worker failure")
    samples = trial.get("samples") or []
    if any(s["active"] != spec["atoms"] or not s["latent"] or s.get("missing")
           for s in samples):
        problems.append("lost feedback, active seeds or model during traffic")
    if spec.get("continuous_maintenance"):
        if len(samples) < 3 or any(
            s["pending"] is None or not s["queues"] or s["input_age_s"] is None
            for s in samples
        ):
            problems.append("insufficient live maintenance evidence")
        if any((s["input_age_s"] or 0) > 30 or s.get("eligible_age_s", 0) > 30
               for s in samples):
            problems.append("live maintenance lag over 30 seconds")
        if any(s["pending"] for s in samples) and len({s["published"] for s in samples}) < 2:
            problems.append("model did not advance under load")
        if samples and samples[-1]["revision"] > 1024 and not samples[-1]["compacted"]:
            problems.append("journal did not advance under load")
    if spec.get("settle_seconds"):
        result = trial.get("automatic_settle", {})
        if not result.get("caught_up") or result["seconds"] > 30 or trial.get("manual_drain"):
            problems.append("automatic catch-up unverified")
    elif spec["stress"]:
        after = trial["manual_drain"].get("after")
        if not after or any(q["catchup"] or q["capped"] for q in after.values()):
            problems.append("maintenance catch-up unverified")
    return problems


def compare(baseline, candidate, *, minimum_samples=1000, minimum_seconds=3600):
    problems = []
    ratios = {}
    old, new = baseline["parameters"], candidate["parameters"]
    for field in ("atoms", "words", "clients", "mix", "stress"):
        if old[field] != new[field]:
            problems.append(f"unmatched {field}")
    for field, default in (
        ("active_limit", None),
        ("hot_limit", None),
        ("segment_events", 64),
        ("value_bytes", 16),
        ("write_trace", False),
        ("checkpoint_every", 0),
        ("sample_seconds", 0),
    ):
        if old.get(field, default) != new.get(field, default):
            problems.append(f"unmatched {field}")
    for name, trial in (("baseline", baseline), ("candidate", candidate)):
        if (
            "seed_lifecycle" in trial
            and trial["seed_lifecycle"].get("active", 0) != trial["parameters"]["atoms"]
        ):
            problems.append(f"{name} active fixture changed")
        spec = trial["parameters"]
        routes = trial["milliseconds_including_failures"]
        if sum(entry["n"] for entry in routes.values()) != spec["calls"]:
            problems.append(f"{name} missing observations")
        # Both trials could omit the same slow class despite matching totals.
        mix = spec["mix"].split(",") if spec["mix"] else MIX
        cycles, remainder = divmod(spec["calls"], len(mix))
        scheduled = {kind: cycles * count for kind, count in Counter(mix).items()}
        for kind in mix[:remainder]:
            scheduled[kind] += 1
        if {kind: row["n"] for kind, row in routes.items()} != scheduled:
            problems.append(f"{name} incorrect observations per class")
        expected = sum(
            routes.get(kind, {}).get("n", 0)
            for kind in ("capture", "transition", "advance", "save", "put", "page")
        )
        if trial.get("commit_checks", 0) != expected:
            problems.append(f"{name} incomplete write verification")
        if (trial["failures"] or trial["maintenance_errors"]
                or trial.get("precheckpoints", {}).get("errors")):
            problems.append(f"{name} failed requests or maintenance")
        if trial["invalid_commits"] or trial["missing_receipts"]:
            problems.append(f"{name} missing or invalid receipts")
        if trial["journal"] != "ok" or trial["replay"] != "ok":
            problems.append(f"{name} journal or replay failure")
        if min(trial["elapsed_s"], spec["calls"] / spec["rate"]) < minimum_seconds:
            problems.append(f"{name} too short")
        if trial["successful_per_s"] < 0.99 * spec["rate"]:
            problems.append(f"{name} fell behind offered load")
        if trial["max_uncollected"] > spec["clients"]:
            problems.append(f"{name} queue exceeded client count")
        if not trial["latent_tokens"]:
            problems.append(f"{name} lacks latent vectors")
        if trial.get("model") and trial["model"]["pending_term_changes"] != 0:
            problems.append(f"{name} pending model inputs")
        problems.extend(f"{name} {reason}" for reason in maintenance_problems(trial))
    if baseline["latent_tokens"] != candidate["latent_tokens"]:
        problems.append("different latent counts")
    old_routes = baseline["milliseconds_including_failures"]
    new_routes = candidate["milliseconds_including_failures"]
    if set(old_routes) != set(new_routes):
        problems.append("different route coverage")
    # A stalled control can manufacture spectacular but meaningless ratios.
    # Report the reasons it failed qualification without publishing speedups.
    comparable = not problems and bool(old_routes)
    if not old_routes:
        problems.append("empty baseline")
    for route in sorted(old_routes.keys() & new_routes.keys()):
        a, b = old_routes[route], new_routes[route]
        if min(a["n"], b["n"]) < minimum_samples:
            problems.append(f"{route} insufficient samples")
            comparable = False
        ratios[route] = round(a["p95"] / max(0.001, b["p95"]), 3)
        if 10 * b["p95"] > a["p95"]:
            problems.append(f"{route} p95 missed 10x")
        if b["p99"] > a["p99"]:
            problems.append(f"{route} p99 regressed")
    rate = baseline["successful_per_s"]
    if not rate or candidate["successful_per_s"] < 10 * rate:
        problems.append("completed throughput missed 10x or no baseline")
    return {
        "pair_passed": not problems,
        "issues": problems,
        "p95_speedup": ratios if comparable else None,
        "rate_ratio": (
            round(candidate["successful_per_s"] / rate, 3) if rate and comparable else None
        ),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    report = compare(
        json.loads(args.baseline.read_text()), json.loads(args.candidate.read_text())
    )
    print(json.dumps(report, indent=2))
    raise SystemExit(0 if report["pair_passed"] else 1)
