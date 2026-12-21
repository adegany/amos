![AMOS banner](amos-banner.png)

# AMOS

[![Python](https://img.shields.io/badge/python-3.10%2B-blue.svg)](pyproject.toml)
[![License](https://img.shields.io/badge/license-Apache--2.0-green.svg)](LICENSE)
[![Tests](https://img.shields.io/badge/tests-pytest-blue.svg)](tests)
[![Storage](https://img.shields.io/badge/SQLite-WAL-lightgrey.svg)](docs/architecture.md)
[![Release](https://img.shields.io/badge/release-v0.10.0--beta-orange.svg)](https://github.com/adegany/amos/releases/tag/v0.10.0)

**AMOS (Agent Memory Operating System)** lets an agent remember a decision,
find the evidence behind it and apply what worked on a previous run. It stores
typed records, their sources and their relationships in SQLite. A client can
ask for an exact record, a ranked selection or a coherent view of a decision
and its history.

An import worker, for example, can remember which delimiter worked for a
particular feed. On its next run it can retrieve the successful outcome,
cite the original observation and use the delimiter on a new file. The worker
owns the decision to act. AMOS owns the memory and its provenance.

**Upgrading from v0.9.1?** Read the [upgrade checklist](docs/operations.md#upgrading-from-v091)
before starting a writer. The HTTP API stays at `/v1`, but new journal
archives require a compatible reader.

## Quick start

Run any example from the repository root with Python 3.10 or later. Each
starts a loopback service on a free port, restarts it on the same temporary
database and checks the result. No model, API key or package installation
is required.

```sh
PYTHONPATH=src python3 -m usage_examples.preference_continuity
PYTHONPATH=src python3 -m usage_examples.successful_action_recall
PYTHONPATH=src python3 -m usage_examples.project_save
```

| Example | What to look for |
| --- | --- |
| [Preference continuity](usage_examples/preference_continuity.py) | The reminder changes from `02:30 PM` to `14:30` and cites the user's words. |
| [Successful action recall](usage_examples/successful_action_recall.py) | The importer reuses Harbor's tab delimiter, accepts SKU `H2` and cites the successful run. |
| [Project save](usage_examples/project_save.py) | A retry returns the original receipt. A competing edit gets HTTP 409 and leaves revision 2 intact. |

[Follow the HTTP calls](usage_examples/README.md#copy-the-write-and-read)
or [try Mirror Agent](usage_examples/mirror_agent/README.md) for an agent
with reasoning, self-models and maintenance.

### Write, reopen and verify a store

Each command opens the same file in a new process. Use a fresh directory for
this walkthrough. The `amos` command is also available after installing the
checkout with `python3 -m pip install -e .`.

```sh
export PYTHONPATH=src
db="$(mktemp -d)/demo.sqlite3"
python3 -m amos.cli --db "$db" init
python3 -m amos.cli --db "$db" commit-atom \
  --type belief --payload '{"claim":"Harbor orders use tab delimiters."}' \
  --idempotency-key harbor-format-v1
python3 -m amos.cli --db "$db" retrieve --cue "Harbor orders"
python3 -m amos.cli --db "$db" verify
```

Find the committed atom ID in `items[].atom_ref`. In the verification output,
check that `journal.status` and `replay.status` are both `ok` at the same
`graph_version`. For embedded use, [write and reopen a store in Python](docs/developer-guide.md#1-run-amos-as-a-service).

### Serve the v1 HTTP API

Start the service in the same terminal. Once it owns the database, send
requests over HTTP. Stop the service before using offline commands on that file.

```sh
python3 -m amos.cli --db "$db" serve --host 127.0.0.1 --port 8765
```

In a second terminal, check readiness and recall the record. If port 8765
is in use, choose a free port and update both the server and client commands.

```sh
curl -fsS http://127.0.0.1:8765/v1/ready
curl -fsS http://127.0.0.1:8765/v1/packets:retrieve \
  -H 'Content-Type: application/json' \
  -d '{"requester":"cli","target_processor":"reasoner","cues":["Harbor orders"]}'
```

Keep this reference server on a trusted interface. The host supplies
identity and scope for ordinary requests. Protected governance operations use
[configured bearer principals](docs/developer-guide.md#3a-adopt-proposals-through-self-ratification).

## What you can build

| Task | AMOS interface |
| --- | --- |
| Keep the source behind a claim | Capture evidence, commit or propose a typed atom, then follow its evidence references. [Write guide](docs/developer-guide.md#3-capture-evidence-before-conclusions) |
| Resume work after a restart | Commit evidence, atoms, edges and version-checked head changes together. Resolve earlier versions by series and inspect the commit receipt. [Transactions](docs/developer-guide.md#atomic-writes-and-retries) |
| Recall useful context | Rank scoped memories using lexical, latent and graph candidates. Inspect conflicts, provenance, omissions and attention scores. [Packets](docs/developer-guide.md#4-retrieve-packets-for-the-current-role) |
| Reconstruct a decision | Compile a revision-bound frame and request more detail from its page descriptors. [Reasoning frames](docs/developer-guide.md#4a-compile-and-page-coherent-reasoning-memory) |
| Continue a conversation | Keep immutable messages ordered separately from interpreted thread revisions. Compile a bounded workspace or rebuild a transcript. [Interaction continuity](docs/developer-guide.md#preserve-interaction-continuity-in-one-canonical-stream) |
| Maintain a durable agent identity | Retrieve role-specific views of capabilities, limitations, commitments, outcomes and corrections. [Identity and processors](docs/developer-guide.md#9-model-durable-agent-identity-separately-from-processors) |
| Govern changes to beliefs and commitments | Separate proposals, adjudications and identity-authored ratification. Inspect dissent and shared evidence ancestry. [Governance](docs/v1-local-contract.md#constitutional-self-ratification) |

## Architecture

```mermaid
flowchart TD
    Host["Agent runtime"] --> HTTP["HTTP API · admission and deadlines"]
    HTTP --> Service["Amos service"]
    Python["In-process Python or offline CLI"] --> Service
    Service --> Write["Validate · check versions · deduplicate"]
    Service --> Read["Pinned reads · exact lookup, ranking and traversal"]
    Write --> Writer["One SQLite writer"]
    Writer --> State[("SQLite WAL · records, journal and indexes")]
    State --> Read
    Read --> Views["Packets, frames, pages and workspaces"]
    State --> Policy["Scheduled policy and optional continuous workers"]
    Policy --> Writer
```

One service process can serve several clients. Reads use independent SQLite
connections. Writes share one queue. A write can change several records and
append several events in one transaction. Search indexes and cached views can
be rebuilt. [Follow a write through commit, recall and replay](docs/architecture.md).

AMOS has no required client package. Hosts can supply a trusted
[memory adapter](docs/developer-guide.md#host-memory-adapters) at startup
to interpret their own payloads. Use the same adapter on every connection
to that database, including maintenance and recovery tools.

The HTTP service starts a scheduled memory-policy worker by default. A
file-backed service can also run separate workers for search-model publication,
journal compaction and idempotency cleanup. The
[operations guide](docs/operations.md) explains when to enable these workers,
how to monitor lag and how to interpret their counters.

### Upgrade and verify the journal

The API remains `/v1`. **New journal snapshots and segments use
`amos-chunks-v2`.** A previous v1-only reader cannot open converted archives.
The current reader accepts retained `zlib-json-v1` bodies for migration.
Follow the [offline upgrade procedure](docs/operations.md#upgrade-an-existing-journal)
before replacing a legacy installation. Keep an independent backup if you
need to recover older payloads beyond the local retention window.

## Current status

The **v1-local** profile uses one SQLite database per service. It ships
with a Python API, a CLI and a standard-library HTTP server. PostgreSQL DDL
describes a future backend. Multi-process writing, replication and external
archive management remain outside this profile.

### Run the benchmark

```sh
python3 benchmarks/benchmark_amos.py --atoms 100 --run-policy --markdown
```

This creates a temporary store, measures writes and reads, runs maintenance
and checks both the journal and replay. In the [v0.10.0 local run](benchmarks/README.md#local-results-for-v0100),
the first 16-atom batch recorded one feedback receipt. Its 20 identical
repeats reused that receipt without joining the writer queue.

For HTTP workloads, see the [project driver](benchmarks/README.md#project-workloads)
and [performance evidence](docs/v1-verification.md#performance-evidence).
The earlier mixed project trials exceeded the queue limit at 100 calls/s.
Sustained production capacity remains unverified.

## Integrate AMOS with Codex or Claude

Give the assistant access to your project and the [AMOS integration skill](skills/amos-integration/SKILL.md).
A useful first request is to trace a single workflow.

> Read <https://raw.githubusercontent.com/adegany/amos/main/skills/amos-integration/SKILL.md>.
> Identify one decision that would improve if the agent remembered a prior
> outcome. Show where the host would write the evidence, how it would recall
> it, and how to verify the effect after a restart.

## Documentation

- [Developer guide](docs/developer-guide.md) · client contracts, retries, feedback and processor packs
- [Architecture](docs/architecture.md) · request flow, storage, maintenance and recovery
- [Operations](docs/operations.md) · server options, monitoring, backups and migration
- [V1-local contract](docs/v1-local-contract.md) · schemas, policy defaults and limits
- [Design spec](docs/design-spec.md) and [roadmap](docs/roadmap.md) · long-term design and remaining work
- [Contributing](CONTRIBUTING.md) · run `python3 -m pytest -q` from the checkout with pytest installed
