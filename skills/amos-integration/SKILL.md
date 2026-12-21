---
name: amos-integration
description: Assess or integrate the Agent Memory Operating System (AMOS) for cross-session user preferences, recall of successful actions, conversation continuity, shared memory, or evidence-backed reasoning.
---

# Integrate AMOS into a project

Start with the example closest to the user's workflow. For a fit assessment, read its write and read functions. For a hands-on trial, run it from an AMOS checkout with Python 3.10+. Each example restarts a temporary service and verifies persisted evidence.

- A user wants the agent to honor a rule in a later session. Run `PYTHONPATH=src python3 -m usage_examples.preference_continuity`. [Preference continuity](https://github.com/adegany/amos/blob/main/usage_examples/preference_continuity.py)
- A worker needs the settings that succeeded for a particular feed. Run `PYTHONPATH=src python3 -m usage_examples.successful_action_recall`. [Successful action recall](https://github.com/adegany/amos/blob/main/usage_examples/successful_action_recall.py)
- A project editor must retry a save without duplicating it or overwriting another edit. Run `PYTHONPATH=src python3 -m usage_examples.project_save`. [Project save](https://github.com/adegany/amos/blob/main/usage_examples/project_save.py)

Use the small HTTP client and before/after checks to adapt one behavior. Reach for Mirror Agent when the project needs to see several AMOS capabilities working together. [Usage guide](https://github.com/adegany/amos/blob/main/usage_examples/README.md) · [Mirror Agent](https://github.com/adegany/amos/tree/main/usage_examples/mirror_agent)

Start in the application that would use memory. Find one question a later request should be able to answer from an earlier event. Trace the code that observes the event, the code that could use it later, and what the application does today. Identify who may see the information and how long the application needs it. If the project is still an idea, work from a representative user story and state your assumptions.

For a fit assessment, keep the project read-only. Name the producer and consumer, the data AMOS would own, the expected benefit, and one test that would demonstrate it. If the existing store already answers the question, show how to verify that behavior and explain what additional requirement would justify AMOS. For an implementation request, connect the chosen workflow through the project's normal entry point and test it.

## Choose the memory contract

| What the application needs | Where to start |
| --- | --- |
| Look up a record already in AMOS by ID | Keep the existing producer. Use `POST /v1/atoms:get` or `POST /v1/evidence:get`. For presentation-only reads, `POST /v1/canonical-records:batch-get` and `POST /v1/evidence:get` support `X-AMOS-Read-Purpose: observation` to avoid recording retrieval feedback. |
| Recall a fact, preference, or observed outcome on a later task | Write the evidence and its typed atom together with `POST /v1/memory-transactions:commit`. If a separate producer already captured the evidence, cite its ID in `POST /v1/atoms:commit`. Retrieve with `POST /v1/packets:retrieve` using cues or typed payload filters. |
| Save a project edited by several clients | Use `POST /v1/canonical-records:batch-get` to read the head and payload together. Commit the successor with the expected reference, head version and a stable operation key. Retry an uncertain outcome with the original request. Reload on a version conflict. |
| Resume a conversation with exact turn order | Read the previous head with `POST /v1/memory-heads:get`. Append each immutable `interaction_event` and its matching `interaction_stream` head update in one `POST /v1/memory-transactions:commit`, binding the next sequence and reply reference to that head. Use `POST /v1/interaction-projections:compile` for a transcript or `POST /v1/cognitive-workspaces:compile` for bounded context anchored on a turn. Version interpreted thread state separately when needed. |
| Explain how a decision arose, including conflicting or superseded evidence | Compile a frame with `POST /v1/reasoning-frames:compile`. Load detail with `POST /v1/reasoning-pages:load` using the returned descriptor, frame ID, revision, and original access context. Recompile on HTTP 409 `stale_revision`. |
| Coordinate multiple agents or recall an agent's own experience | Share one logical service. Give each durable agent a stable `agent_id` across model changes. Set `target_processor` to the current role. Use `POST /v1/shared-views:retrieve` for shared coordination, `POST /v1/self-awareness:retrieve` for a self-model, or `POST /v1/agentic-recall:retrieve` for past actions and outcomes. |
| Learn from repeated observations or adopt a model-suggested belief | Producers that know the relationships can supply `payload.semantic_facets` or `payload.graph_relations` for built-in maintenance. Send inferred claims with evidence to `POST /v1/atoms:propose`. Adoption through `POST /v1/proposals:ratify` requires an adjudication from the same authenticated identity. [Governance contract](https://github.com/adegany/amos/blob/main/docs/developer-guide.md#3a-adopt-proposals-through-self-ratification) |

Use the AMOS revision deployed by the project for exact request and response shapes. These upstream links also name the paths in a local checkout. [Developer guide](https://github.com/adegany/amos/blob/main/docs/developer-guide.md) · [JSON schemas](https://github.com/adegany/amos/tree/main/schemas) · [HTTP examples and tests](https://github.com/adegany/amos/blob/main/tests/test_cli_http.py)

## Connect the application

- **Service ownership.** Reuse the project's AMOS service if it has one. The v1-local deployment is one HTTP process owning one SQLite database. Clients in any language can call it through a small adapter. An isolated Python experiment can also use `from amos import Amos` with its own database. Treat PostgreSQL and multiple writer processes as roadmap items when assessing fit. [Deployment contract](https://github.com/adegany/amos/blob/main/docs/v1-local-contract.md#13-deployment-topology)
- **Visibility.** Derive scope, actor, requester, and processor from trusted application state. Set scope and access policy on both evidence and atoms. An empty record scope is globally eligible and visibility defaults to `all`. Keep the service behind the application's authentication boundary. Protected governance calls use a server-configured bearer principal. Keep external actions, permissions, job queues, and delivery receipts in the host application.
- **Writes.** Capture what the source actually observed. On capture, atom commits, and memory transactions, derive an idempotency key from the source event and operation. If the response is lost, resend the same actor, key, and payload on those endpoints. For writes such as `atoms:propose` that lack this guarantee, reconcile the original result before resending. On a compare-and-swap conflict, reread the head and reconcile before constructing a new write. Acknowledge persistence only after AMOS confirms it.
- **Reads.** For associative packets, set task-specific cues, scope, processor role, `max_items`, and `token_or_byte_budget`. Use `operational_recall` for active memory, `deliberation` to consider candidates and counterevidence, and `historical_review` for past states. Show relevant provenance, conflicts, and limits on what was recalled. If a model selects a memory, give it request-local handles and resolve them against the retained AMOS response. Send `POST /v1/retrieval-outcomes` feedback for material use or correction. Mere exposure is neutral.
- **Existing data and failures.** Import history only when the chosen workflow needs it, preserving source IDs and visibility. If a business transaction must produce memory, use its durable event or outbox to deliver a replay-safe write. Decide what the host can still do if recall is unavailable and which operations require a confirmed write. For retryable HTTP 503s, use backoff with jitter within the caller's deadline and honor `retry_after_ms` when supplied.

## Verify an implementation

For a writing integration, repeat the same source event through the host entry point and check that it yields a single logical memory. For a read-only integration, start with a known record from the existing producer. In a fresh request or session, recall the intended value and trace it back to the source. With scoped or private data, verify that another tenant or unauthorized role receives no protected content. For an interaction stream, also exercise competing appends. For paged reasoning, exercise a stale descriptor. `GET /v1/verify` checks journal integrity and replay on the trial database.

Report the application files and hooks used, the behavior observed on that later request, and any remaining limits that affect the user's decision.
