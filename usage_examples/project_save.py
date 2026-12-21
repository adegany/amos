"""Retry a project save and reject a competing edit based on an old revision."""

import json
from urllib.error import HTTPError

from amos.schemas import digest

from .memory_http import Memory

SERIES = {"series_kind": "project_work", "series_id": "harbor"}


def read_project(memory):
    batch = memory.post("canonical-records:batch-get", {
        "scope": memory.scope,
        "requester": memory.actor,
        "target_processor": "planner",
        "heads": [SERIES],
        "payload_only": True,
    })
    head, = batch["heads"]
    if head["status"] != "found":
        raise LookupError("The Harbor project is missing or inaccessible")
    payload = batch["items_by_id"][head["head_ref"]]["payload"]
    return head, payload, batch.get("supports_prior_read", False)


def prepare_save(memory, operation_id, objective, previous=None):
    # A new project starts with a null reference and version zero.
    ref, version = None, 0
    request = {
        "actor": memory.actor,
        "scope": memory.scope,
        "idempotency_key": operation_id,
        "receipt_source_type": "project.save",
    }
    if previous is not None:
        head, payload, supports_guard = previous
        ref, version = head["head_ref"], head["head_version"]
        if supports_guard:
            request["prior_read"] = {
                "target_processor": "planner",
                "payload_digest": digest(payload),
            }
    successor = f"goal:{operation_id}"
    request["atoms"] = [{
        "id": successor,
        "type": "goal",
        "payload": {
            "project_ref": SERIES["series_id"],
            "objective": objective,
            "revision": version + 1,
        },
    }]
    request["head_updates"] = [{
        **SERIES,
        "new_head_ref": successor,
        "expected_head_ref": ref,
        "expected_head_version": version,
    }]
    return request


def first_session(url):
    memory = Memory(url, "service:imports", {"project": "harbor"})
    initial = prepare_save(memory, "harbor:create", "Review the import")
    memory.post("memory-transactions:commit", initial)
    print("Created  Harbor revision 1.")


def next_session(url):
    memory = Memory(url, "service:imports", {"project": "harbor"})
    base = read_project(memory)
    save = prepare_save(memory, "harbor:check", "Check the imported rows", base)
    competing = prepare_save(memory, "harbor:publish", "Publish the report", base)

    # Simulate a lost response. Resend the original request unchanged.
    receipt = memory.post("memory-transactions:commit", save)
    retry = memory.post("memory-transactions:commit", save)
    assert retry == receipt
    print("Retried  Same commit", retry["event_id"])

    try:
        memory.post("memory-transactions:commit", competing)
    except HTTPError as error:
        with error:
            if error.code != 409 or json.load(error)["code"] != "compare_and_swap_conflict":
                raise
    else:
        raise AssertionError("A stale edit overwrote the project")

    # Review the winning edit before deciding whether to prepare a new one.
    head, payload, _ = read_project(memory)
    assert head["head_version"] == 2 and head["journal_event_id"] == receipt["event_id"]
    assert payload["objective"] == "Check the imported rows"
    source = memory.evidence(receipt["receipt_id"])
    assert source["payload"]["event_id"] == receipt["event_id"]
    print("Conflict Stale edit rejected. Revision 2 kept the goal", repr(payload["objective"]))
    print("Receipt ", source["evidence_id"])


if __name__ == "__main__":
    from .trial import run_trial

    run_trial(first_session, next_session)
