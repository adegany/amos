"""Compare baseline and candidate on identical disposable revisions and clocks."""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def create_fixture(db):
    for n in range(36):
        db.commit_atom(
            {
                "id": f"item-{n}",
                "type": "belief",
                "scope": {"namespace": "public"},
                "payload": {
                    "project_ref": f"p{n % 3}",
                    "claim": f"orchard report {n} – café " + ("apples " * (n + 1)),
                    "details": {"phase": "early", "color": "red"},
                },
            }
        )
    db.commit_atom(
        {
            "id": "correction",
            "type": "belief",
            "scope": {"namespace": "public"},
            "supersedes": ["item-0"],
            "payload": {"project_ref": "p0", "claim": "orchard correction 反例"},
        }
    )
    db.commit_atom(
        {
            "id": "hidden",
            "type": "belief",
            "scope": {"namespace": "private"},
            "payload": {"claim": "orchard classified"},
        }
    )
    db.indexes.rebuild()


def evaluate(db):
    import amos.reasoning_service as reasoning
    from amos.request_context import request_context
    from amos.schemas import canonical_json

    reasoning.utc_now = lambda: "2026-12-14T15:01:20.100000Z"
    db.retrieval._seconds_since = lambda stamp: 600
    args = {"scope": {"namespace": "public"}, "requester": "me", "run_policy": False}
    out = {}
    with request_context(
        deadline_epoch_seconds=None, request_id="replay", record_read_effects=False
    ):
        for cue in ("orchard", "early red", "p0 apples", "orchard correction"):
            packet = db.retrieve_packet(cues=[cue], **args)
            items = [
                (
                    i["atom_ref"],
                    i["score"],
                    i["rank"],
                    i["score_components"],
                    i["association_trace"],
                )
                for i in packet["items"]
            ]
            assert items and "hidden" not in {i[0] for i in items}
            out[cue] = items
        for scoped in (False, True):
            for size in (1900, 2000, 2047, 2048, 2049, 3500, 4000, 6000):
                frame = db.compile_memory_frame(
                    need="orchard report correction",
                    purpose="check",
                    task_context={
                        "project_id": "p0",
                        "require_scoped_seeds": scoped,
                        "bind_page_sources": True,
                    },
                    token_or_byte_budget={"tokens": size},
                    **args,
                )
                assert "hidden" not in frame["source_atom_refs"]
                assert (
                    frame["budget"]["used_bytes"]
                    == len(canonical_json(frame))
                    <= size * 4
                )
                assert frame["budget"][
                    "used_items"
                ] == db.reasoning._recursive_list_items(frame)
                pages = [
                    db.load_memory_page(
                        page=p,
                        frame_id=frame["frame_id"],
                        revision=frame["revision"],
                        **args,
                    )
                    for p in frame["page_index"]
                ]
                out[f"frame-{scoped}-{size}"] = [frame, pages]
    return out


def child(root, fixture, output, seed):
    sys.path.insert(0, str(root / "src"))
    from amos import Amos

    db = Amos(fixture)
    try:
        if seed:
            create_fixture(db)
        else:
            start = time.perf_counter()
            results = evaluate(db)
            print(
                root.name, "elapsed", round(time.perf_counter() - start, 3), flush=True
            )
            output.write_text(json.dumps(results, sort_keys=True))
    finally:
        db.close()


def main():
    if not __debug__:
        raise ValueError("Comparison requires an interpreter without -O")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path, help="baseline AMOS source checkout")
    args = parser.parse_args()
    current = Path(__file__).resolve().parents[1]
    # A missing tree could silently import the candidate from PYTHONPATH.
    if not (args.baseline / "src" / "amos" / "__init__.py").is_file():
        parser.error("baseline must contain src/amos/__init__.py")
    with tempfile.TemporaryDirectory(prefix="amos-compare-") as work:
        work = Path(work)

        def run(root, database, output, mode):
            subprocess.run(
                [
                    sys.executable,
                    "-B",
                    __file__,
                    "--child",
                    str(root.resolve()),
                    str(database),
                    str(output),
                    mode,
                ],
                check=True,
            )

        source = work / "fixture.db"
        run(args.baseline, source, work / "unused", "create")
        results = []
        for index, root in enumerate((args.baseline, current)):
            path = work / f"copy-{index}.db"
            output = work / f"results-{index}.json"
            shutil.copyfile(source, path)
            run(root, path, output, "read")
            results.append(json.loads(output.read_text()))
        old, new = results
        mismatches = sorted(k for k in old.keys() | new.keys() if old.get(k) != new.get(k))

        def page_count(cases):
            return sum(len(v[1]) for k, v in cases.items() if k.startswith("frame-"))

        print(
            json.dumps(
                {
                    "cases": len(old),
                    "mismatches": mismatches,
                    "pages": page_count(old),
                    "candidate_pages": page_count(new),
                }
            )
        )
        if mismatches:
            raise SystemExit(1)


if __name__ == "__main__":
    if len(sys.argv) == 6 and sys.argv[1] == "--child":
        child(*map(Path, sys.argv[2:5]), sys.argv[5] == "create")
    else:
        main()
