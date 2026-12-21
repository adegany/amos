# How AMOS stores and recalls memory

The [v1-local profile](v1-local-contract.md) runs in one process with one
service-owned SQLite database. The [HTTP adapter](../src/amos/http_api.py)
lends each active request an [`Amos` instance](../src/amos/service.py) with
its own connection. The CLI and embedded Python callers use the same service
API. The shared writer queue and maintenance coordination live in that process.

## Follow a project save

Suppose two clients read the same project and try to publish a successor.
The project head identifies a typed series by scope, kind and ID. It points to
a specific atom and carries the series version. That version orders one
project. The graph version counts journal events across the store.

1. **Read a consistent base.** `POST /v1/canonical-records:batch-get` resolves
   exact records and heads together. The client keeps the prior reference and
   version. A client that negotiated `prior_read` may also keep the digest of
   the exact payload it read.
2. **Prepare the change.** The client supplies a stable actor, idempotency
   key, source records, successor atom and expected head. The
   [transaction service](../src/amos/continuity_service.py) freezes the inputs
   and prepares reusable work before entering the writer where possible.
3. **Check under the writer.** A retry of the same committed request resolves
   through the stored key. A changed request under the same key conflicts.
   For new work, AMOS checks access, identity, references and the expected
   head against current state. The optional prior-read guard rechecks visibility
   and the payload digest. A second writer starting from a displaced head must
   refresh before proposing a different update.
4. **Commit once.** SQLite commits the canonical records, head changes,
   journal events and retry state together. With a bundled project capture
   and receipt, one commit produces three linked events in order. They record
   the incoming evidence, memory transaction and receipt evidence. A failure
   before commit rolls back the entire group.
5. **Read the result.** A caller that lost the reply can retry the original
   request. `POST /v1/memory-transactions:observe` exposes an access-filtered
   commit boundary by event ID. `POST /v1/memory-series:versions:get` resolves
   historical versions. Neither operation decides whether the claim was true.

Run the [competing edits example](../usage_examples/project_save.py) to see
a retry succeed and a stale save fail. The
[client guide](developer-guide.md#atomic-writes-and-retries) covers
negotiation and the [failure tests](../tests/test_transaction_capture.py)
exercise conflicting keys, aborted commits and recovery after process exit.

## What persists

| State | Role and recovery |
| --- | --- |
| Atoms, evidence, edges and tombstones | Typed content, sources, relationships, lifecycle and access metadata. The host remains responsible for external objects named by a source reference. |
| Series heads and version history | Indexed projections of committed transitions. An interaction stream orders immutable messages. A separate discourse head versions interpretations of those messages. |
| Journal, snapshots and receipts | Checksum-linked events define the commit order. Retained snapshots plus the live tail support replay. Older compact receipts preserve identifiers and checksums after event bodies expire. |
| Idempotency records | Bind a caller's key to a request digest and result. Cleanup can reduce a large reply to a receipt. Repeating the key cannot recover discarded bytes. |
| Text rows, model inputs, latent vectors and packet cache | Derived state. A new canonical revision invalidates older packet-cache keys. A bounded number of stale rows can be retired on each ordinary write. |
| Retrieval feedback | Packet membership lets AMOS check which records were actually returned. A client can report use or correction even after the response cache evicts an entry. |

### Compact projects are a client format

A client can keep a project head small by moving older operation results or
large work directories to immutable evidence pages. It stores the root
references and digests in the head. On an eligible update the client sends
only the changed pages, the expected head revision and the new head.
AMOS verifies evidence identity and visibility, checks the expected revision
and commits the pages, head and requested receipts together.

The client chooses the layout, decides when to create a new base and
reconstructs the complete record. Changing server flags does not convert
stored projects. Preserve the pages and compatible readers for historical
revisions, even after disabling compact writes. The
[operation history](amos-project-operations.md#what-changed) and
[directory](amos-project-directory.md#why-the-size-of-a-project-mattered)
studies document one workload's choices and measurements.

### Host-specific semantics

The default service indexes payload values and applies the configured AMOS
lifecycle policy. An optional [memory adapter](developer-guide.md#host-memory-adapters)
supplies search projections and domain rules through a trusted startup
processor. Request connections and scheduled workers use the same configuration.
The adapter runs locally. It receives no database connection and adds no
client round trips. AMOS owns authorization, transaction boundaries, revision
checks and journal replay.

## How a read becomes context

The [store](../src/amos/store.py) pins a WAL snapshot for composite reads.
It releases the snapshot before writing any pending cache entries or feedback
receipts in one short transaction. A reader can finish assembling a coherent
response while canonical writes continue.

Canonical batches and exact evidence reads retain a compact feedback receipt.
They still resolve records and check visibility on every request. Inside the
snapshot, AMOS compares the packet ID, graph version and feedback contents
with the stored receipt. If all three match, that receipt needs no write.
A batch with even one new receipt still joins the writer queue once. This
[optimization](../tests/test_observation_reads.py) preserves delayed feedback.
It is independent of packet-cache hits and display-only observation mode.

- **Exact reads** resolve supplied IDs or typed heads. A missing or hidden
  reference never authorizes substituting a similar record. Use observation
  reads for dashboards that do not need feedback receipts.
- **Associative packets** combine a bounded candidate scan with lexical,
  latent and graph candidates. [Ranking](../src/amos/retrieval_service.py)
  uses the requested scope, role, lifecycle mode, cues and attention context.
  Inspect conflicts, omissions, degradation and truncation before relying
  on a result. A high score confers no authority.
- **Reasoning frames** group related records into coherent units under a
  byte or token budget. A descriptor identifies detail that can be loaded on demand.
  The runtime retains the descriptor and revision. [Page loading](developer-guide.md#4a-compile-and-page-coherent-reasoning-memory)
  checks the version and visibility again.
- **Cognitive workspaces** start with a canonical interaction, protect the
  reply chain and linked thread context, then add permitted context within
  the remaining budget. An interaction projection can rebuild an ordered
  transcript independently of ranking.

For `skill_discovery`, the packet request supports matching each cue against
skill content and following typed relationships. An adapter can identify
exclusion phrases and eligible `rel:part_of` links. Payload filters can constrain the initial candidates or the
final results after graph activation.

`operational_recall` uses active memory. `deliberation` adds proposals and
requires conflicts and counterevidence. `historical_review` admits earlier
lifecycle states subject to access rules. For protected transitions, the
[governance service](../src/amos/governance_service.py) checks the authenticated
identity, adjudication, standing and required evidence. Clients own external
permissions, scheduling, side effects and approval decisions.

## Maintaining a changing store

The [scheduled policy](../src/amos/policy_service.py) evaluates due work,
including reference repair, deterministic distillation, the Semantic Maintenance
Processor, stewardship, decay, storage cleanup and index refresh. Domain
processors receive bounded evidence and return proposals. Policy gates decide
which low-risk changes may commit and which require review.

With [continuous workers](operations.md#choose-a-server-profile), three
connections independently publish the search model, compact the journal and
reduce stored retry responses. These workers still share SQLite's single writer
with foreground requests. They can reduce the time maintenance waits for a
policy pass. A long transaction can still delay unrelated requests.

### Storage cleanup under concurrent writes

Cleanup first selects expired candidates. When there are candidates, it starts
tracking changes before pinning the read snapshot used to scan payloads and
evidence. SQLite triggers record IDs for inserted or updated atoms and new
head assignments while the scan is active. A new head can expose dependencies
in a previously archived record. The change log holds no payloads.

Before each deletion batch, a fresh read checks the changed owners. After
acquiring the writer, cleanup verifies that the scan ID and change sequence
still match. It looks up current heads, leases and both directions of active
edges by candidate ID and rechecks each candidate's version, scope and
retention rules. Tombstones, journal receipts, projection removal and packet
purging commit together.

The tracker allows 256 changes during a scan. Overflow invalidates the scan
and stops further tracking, bounding storage even if the planner crashes.
A concurrent planner can replace the scan. If the scan becomes invalid or a
change arrives between the read and write transactions, cleanup leaves the
remaining candidates for a fresh pass. Earlier committed batches stand.

### Search freshness

Atom mutations update lexical rows transactionally. The
[index service](../src/amos/index_service.py) captures term counts and document
frequencies at one text revision and computes the latent projection from those
inputs. At publication it rechecks the previous model, changes to indexed terms,
visibility and applicable worker policy. An unrelated journal event need not
invalidate that work.

When inputs advance in a supported way, AMOS can publish a complete model for
the earlier captured revision and report it as stale. The online path also
accounts for terms removed by successful head replacements. It never combines
older vectors with newer counts. An unsafe change discards the candidate and
keeps the last usable model. Check pending inputs and freshness alongside
worker completions.

### Journal storage

AMOS appends live events and later moves a verified prefix into compressed
segments. A snapshot represents replay state through a specific event and
checksum. The [v2 codec](../src/amos/journal_chunks.py) stores manifests and
content-addressed chunks. A partial index covers only segments with retained
payloads. The worker prepares event locations and receipts before requesting
the writer. It then rechecks the prior snapshot and the selected event IDs,
checksums and graph versions. One transaction pins the referenced chunks,
publishes the segment and snapshot, retires older payloads and removes the
published events from the live tail.

The worker stages or deletes up to 32 chunks and 1 MiB of compressed
payload per transaction. A larger chunk gets its own transaction. Cleanup
selects recent unpinned chunks before requesting the writer and rechecks each
pin at deletion. The partitioned worker releases the writer before requesting
a passive WAL checkpoint after publication. It can also checkpoint between
large staging or cleanup batches. A reader may defer some checkpoint work.

The continuous journal worker can extend eligible snapshots with changes.
Partitioning seals the changing suffix after 16 steps or a 1 MiB target,
allowing later snapshots to share sealed data. The sorted list of known edge
IDs includes retired IDs. On a partitioned extension the worker splits this
list at content-dependent boundaries, so an insertion can reuse unchanged
chunks farther along the list. The manifest records the lengths and digests.
Readers concatenate the same canonical JSON bytes.

For stewardship, decay, cleanup, reference repair and projected retrieval
feedback, the worker appends complete projections. When maintenance removes
an atom or edge, it rewrites every map containing that ID at the same
position in the new manifest. The old generation keeps its pins.
The worker caches map keys with verified chunk digests and checks the compressed
bytes again on each pass. Direct deletion, legacy feedback that needs a prior edge,
unsupported edits and manifest limits can still require a full rebuild. Both paths
use the same codec. [Verification and recovery](operations.md#verify-and-recover)
describe what can still be checked after payload retention expires.
