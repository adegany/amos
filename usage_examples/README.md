# Try one memory behavior

Run any command below from the AMOS repository root with Python 3.10+.
The [trial helper](trial.py) starts a service on a free loopback port,
closes it and starts a second service on the same temporary SQLite file.
Each script checks the result and removes its database on exit.

## Remember a user's preference

```sh
PYTHONPATH=src python3 -m usage_examples.preference_continuity
```

1. The script asks the reminder agent to display a reminder for 2:30 in the afternoon. Its default reply is `Reminder at 02:30 PM.`
2. The user says “Use 24-hour time.” The host recognizes that explicit command and commits the exact words as evidence alongside a typed `preference`.
3. After a service restart, the same reminder request produces `Reminder at 14:30.` The example prints the atom ID, resolves its evidence ID, and checks the original words.

In [the reminder agent](preference_continuity.py), `set_preference` handles
an explicit rule. `reminder` recalls it by user and purpose. This example
stores one preference. If users can change their minds, explicitly supersede
the old rule or use a versioned head. The first ranked item need not be
the most recent one.

## Reuse a successful action outcome

```sh
PYTHONPATH=src python3 -m usage_examples.successful_action_recall
```

1. The Harbor feed has a tab-separated header. The worker tries its comma default and accepts zero rows. A tab retry succeeds. A second feed, Delta, succeeds with a comma.
2. The worker commits an `action_outcome` for each attempt, with the delimiter, accepted row count, and source run.
3. After a restart, the worker asks for Harbor outcomes with status `success`. Exactly one result qualifies. The worker applies its delimiter to a new input, imports SKU `H2`, and prints the atom and evidence for the choice.

Follow [run_import](successful_action_recall.py) to see where recall changes
the delimiter passed to the CSV parser. The worker queries by feed name
and status, then calls `record_attempt` to save the new outcome.

## Retry a save and reject a stale edit

```sh
PYTHONPATH=src python3 -m usage_examples.project_save
```

1. The importer creates the Harbor project. After a restart,
   `read_project` fetches the revision 1 head and its payload in one request.
2. Two edits start from that revision. The first changes the objective to
   “Check the imported rows.” Resending the identical request returns the
   same event and receipt IDs.
3. The competing edit tries to publish the report using the old head.
   The service returns HTTP 409. The script reloads revision 2, checks its
   objective and resolves the stored receipt to the winning event.

In [prepare_save](project_save.py), the expected reference and version
protect the head. If the server advertises `supports_prior_read`, the example
also uses `amos.schemas.digest` to bind the stored payload. Keep an unchanged
copy of the request until a retry is resolved. After a conflict, review the
current payload before preparing another edit under a new key.
[Transaction guide](../docs/developer-guide.md#atomic-writes-and-retries)

## Copy the write and read

Construct [Memory](memory_http.py) with your AMOS service URL and the actor
and scope supplied by your trusted runtime. The preference and import examples
use a globally unique message or run ID as the source reference and retry key.
The project example uses one stable key per intended edit.

| Operation | What the examples send or receive |
| --- | --- |
| `POST /v1/memory-transactions:commit` | Store evidence with a typed atom, or commit a successor atom with a version-checked head update. |
| `POST /v1/canonical-records:batch-get` | Resolve the project head and its payload in one snapshot. Look up the payload in `items_by_id` using the visible head reference. |
| `POST /v1/packets:retrieve` | Get matching visible items by atom type and payload fields. Apply the returned payload and keep its `atom_ref` and `evidence_refs` for citation. |
| `POST /v1/evidence:get` | Resolve a citation to the original message, import observation or project receipt. |

## Explore Mirror Agent

Run the full reference agent to see how role-specific recall, self-models, reasoning frames, and governed maintenance interact. [Mirror Agent walkthrough](mirror_agent/README.md)
