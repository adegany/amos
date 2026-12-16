"""Read-only projections for scheduled maintenance. Canonical writes stay in policy."""

from __future__ import annotations

import json
from collections import defaultdict

from ._service_support import maintenance_scope_visible, scope_visible


class PolicyWorkset:
    """Use on the dedicated background connection, never for foreground visibility."""

    def __init__(self, store):
        self.store = store
        self.conn = store.conn

    def references(self, scope, limit):
        """Fetch only records needing repair. Resolve namespaces in the same snapshot."""
        def select(table, where, order, budget):
            if budget <= 0:
                return []
            result = []
            for row in self.conn.execute(f"""
                SELECT * FROM {table} AS r
                WHERE deleted=0 AND {where} AND evidence_refs<>'[]'
                AND (EXISTS (
                    SELECT 1 FROM json_each(r.evidence_refs) AS x
                    WHERE x.type<>'text' OR trim(x.value)<>x.value OR x.value=''
                       OR NOT EXISTS (SELECT 1 FROM amos_evidence e WHERE e.evidence_id=x.value)
                ) OR json_array_length(r.evidence_refs)<>(
                    SELECT count(DISTINCT value) FROM json_each(r.evidence_refs)
                )) {order}
            """):
                record = self.store._row_dict(row)
                if maintenance_scope_visible(record["scope"], scope):
                    result.append(record)
                    if len(result) == budget:
                        break
            return result

        with self.store.read_snapshot():
            revision = self.store.memory_revision()
            atoms = select("amos_atoms", "lifecycle_state IN ('active','proposed')",
                           "ORDER BY updated_at DESC", limit)
            edges = select("amos_edges", "lifecycle_state='active'", "ORDER BY rowid", limit-len(atoms))
            refs = sorted({str(r).strip() for item in atoms + edges for r in item["evidence_refs"]})
            atom_refs, evidence_refs = set(), set()
            for i in range(0, len(refs), 400):
                for ref, rows in self.store.reference_records(refs[i:i+400]).items():
                    for row in rows:
                        (atom_refs if row["kind"] == "atom" else evidence_refs).add(ref)
            return revision, atoms, edges, atom_refs, evidence_refs

    def smp(self, scope, limit):
        # A global SMP request sees only global scopes. This differs from a
        # global maintenance request, which is compatible with every scope.
        with self.store.read_snapshot():
            visible = []
            total = 0
            for encoded, count in self.conn.execute(
                "SELECT scope,count(*) FROM amos_atoms WHERE deleted=0 GROUP BY scope"
            ):
                if scope_visible(json.loads(encoded), scope):
                    visible.append(encoded)
                    total += count
            rows = self.conn.execute("""
                SELECT * FROM amos_atoms WHERE deleted=0 AND scope IN (SELECT value FROM json_each(?))
                ORDER BY coalesce(nullif(observed_at,''),nullif(updated_at,''),created_at) DESC,
                         id DESC LIMIT ?
            """, (json.dumps(visible), limit)) if total else ()
            return [self.store._row_dict(row) for row in rows], total

    def evidence(self, refs, limit):
        # Preserve source order for equal timestamps, including a database
        # whose evidence identifiers sort differently from insertion order.
        with self.store.read_snapshot():
            count = self.conn.execute("SELECT count(*) FROM amos_evidence").fetchone()[0]
            if not limit:
                return [], count
            selected = self.conn.execute("""
                SELECT evidence_id FROM amos_evidence
                WHERE evidence_id IN (SELECT value FROM json_each(?))
                ORDER BY captured_at, rowid LIMIT ?
            """, (json.dumps(sorted(refs)), limit)).fetchall() if refs else []
            ids = [row[0] for row in selected]
            if len(ids) < limit:
                ids.extend(row[0] for row in self.conn.execute("""
                    SELECT evidence_id FROM amos_evidence
                    WHERE evidence_id NOT IN (SELECT value FROM json_each(?))
                    ORDER BY captured_at, rowid LIMIT ?
                """, (json.dumps(ids), limit - len(ids))))
            return [self.store.get_evidence(ref) for ref in ids], count

    def steward(self, scope, cursor, limit):
        """Keep global duplicate and contradiction analysis, load vectors only for the window."""
        rows = self.conn.execute("""
            SELECT id, type, lifecycle_state, payload, scope, created_at, updated_at, deleted
            FROM amos_atoms WHERE deleted=0 AND lifecycle_state='active' ORDER BY id
        """)
        atoms = []
        for row in rows:
            atom = self.store._row_dict(row)
            if maintenance_scope_visible(atom["scope"], scope):
                atoms.append(atom)
        start = next((i for i, a in enumerate(atoms) if a["id"] > cursor), len(atoms))
        for offset in range(min(limit, len(atoms))):
            i = (start + offset) % len(atoms)
            atoms[i] = self.store.get_atom(atoms[i]["id"])
        return atoms

    def steward_edges(self, attachments):
        """Check all endpoints, including ones outside the rotating atom window."""
        invalid, proposed = [], []
        rows = self.conn.execute("""
            WITH active AS (
                SELECT id FROM amos_atoms WHERE deleted=0 AND lifecycle_state='active'
            ), pending AS (
                SELECT id FROM amos_atoms WHERE deleted=0 AND lifecycle_state='proposed'
            )
            SELECT edge_id, relation FROM amos_edges WHERE deleted=0 AND (
                (relation IN (SELECT value FROM json_each(?))
                 AND (source_ref NOT IN active OR target_ref NOT IN active))
                OR (lifecycle_state='active' AND
                    (source_ref IN pending OR target_ref IN pending))
            )
        """, (json.dumps(sorted(attachments)),))
        for key, relation in rows:
            # Proposed endpoints also invalidate attachments. Give that rule priority.
            (invalid if relation in attachments else proposed).append(key)
        return invalid, proposed, self.store.edge_count()

    def coverage_rows(self):
        return (self.store._row_dict(row) for row in self.conn.execute("""
            SELECT payload, evidence_refs, lifecycle_state, deleted FROM amos_atoms
            WHERE type='semantic' AND lifecycle_state='active' AND deleted=0
        """))

    def replacements(self):
        result = defaultdict(list)
        for target, source in self.conn.execute("""
            SELECT DISTINCT e.target_ref, e.source_ref
              FROM amos_edges e JOIN amos_atoms a ON a.id=e.source_ref
              JOIN amos_atoms b ON b.id=e.target_ref
             WHERE e.deleted=0 AND e.lifecycle_state='active' AND e.relation='rel:supersedes'
               AND a.deleted=0 AND a.lifecycle_state='active'
               AND b.deleted=0 AND b.lifecycle_state IN ('active','superseded')
             ORDER BY e.target_ref, e.source_ref
        """):
            result[target].append(source)
        return dict(result)

    def head_refs(self, scope, *, candidates=None):
        if candidates is not None:
            return {row[0] for row in self.conn.execute(
                "SELECT head_ref FROM amos_memory_heads WHERE head_ref IN (SELECT value FROM json_each(?))",
                (json.dumps(candidates),),
            )}
        if not scope:
            return {row[0] for row in self.conn.execute("SELECT head_ref FROM amos_memory_heads")}
        return {ref for ref, encoded in self.conn.execute("SELECT head_ref,scope FROM amos_memory_heads")
                if maintenance_scope_visible(json.loads(encoded), scope)}

    def head_actions(self, refs, terminal_profiles):
        # Fetch archived heads for restoration and possible terminal heads for review.
        params = (json.dumps(sorted(refs)), bool(terminal_profiles), json.dumps(list(terminal_profiles)))
        return [self.store._row_dict(row) for row in self.conn.execute("""
            SELECT * FROM amos_atoms WHERE id IN (SELECT value FROM json_each(?)) AND deleted=0
              AND (lifecycle_state='archived' OR (lifecycle_state='active' AND (
                  json_type(decay_policy,'$.retain_archived_head')='true'
                  OR (? AND json_extract(payload,'$.profile') IN (SELECT value FROM json_each(?)))
              ))) ORDER BY id
        """, params)]

    def satisfied_commitments(self):
        return {r[0] for r in self.conn.execute(
            "SELECT target_ref FROM amos_edges WHERE relation='rel:satisfied_commitment'"
        ) if r[0]}

    def cleanup_candidates(self):
        return (self.store._row_dict(r) for r in self.conn.execute("""
            SELECT id, scope, type, deleted, lifecycle_state, health_status,
                   version, last_accessed, updated_at, observed_at
              FROM amos_atoms WHERE deleted=1 OR lifecycle_state IN ('superseded','archived')
                                  OR health_status='stale'
        """))

    def window(self, request, effective_limit):
        # Coverage describes the typed candidates before one-hop expansion.
        clauses = ["deleted=0"]
        params = []
        if request.lifecycle_states:
            clauses.append("lifecycle_state IN (SELECT value FROM json_each(?))")
            params.append(json.dumps(request.lifecycle_states))
        visible = self.conn.execute(
            "SELECT count(*) FROM amos_atoms WHERE " + " AND ".join(clauses), params
        ).fetchone()[0]
        if request.atom_types:
            clauses.append("type IN (SELECT value FROM json_each(?))")
            params.append(json.dumps(request.atom_types))
        where = " AND ".join(clauses)
        by_type, by_state = defaultdict(int), defaultdict(int)
        for kind, state, n in self.conn.execute(
            f"SELECT type, lifecycle_state, count(*) FROM amos_atoms WHERE {where} "
            "GROUP BY type, lifecycle_state", params
        ):
            by_type[kind] += n
            by_state[state] += n
        atoms = self.store.list_atoms_filtered(
            types=list(request.atom_types) or None,
            lifecycle_states=list(request.lifecycle_states) or None,
            prioritize_hot=True, limit=effective_limit,
        )
        ids = [a["id"] for a in atoms]
        incident = """deleted=0 AND
            (source_ref IN (SELECT value FROM json_each(:ids))
             OR target_ref IN (SELECT value FROM json_each(:ids)))"""
        if request.include_graph_neighbors and ids and len(ids) < effective_limit:
            rows = self.conn.execute(
                f"SELECT source_ref, target_ref FROM amos_edges WHERE {incident}",
                {"ids": json.dumps(ids)},
            )
            neighbors = {ref for row in rows for ref in row}.difference(ids)
            extra = self.store.list_atoms_filtered(
                atom_ids=list(neighbors), lifecycle_states=list(request.lifecycle_states) or None,
                prioritize_hot=True, limit=effective_limit - len(ids),
            )
            atoms.extend(extra)
            ids.extend(a["id"] for a in extra)
        edges = [self.store._row_dict(row) for row in self.conn.execute(
            f"SELECT * FROM amos_edges WHERE {incident} ORDER BY rowid", {"ids": json.dumps(ids)}
        )]
        return atoms, edges, visible, by_state, by_type

    def decay_atoms(self, heads, replacements, require_policy, *, include_head_payloads):
        # Active heads count toward capacity but are never policyless victims.
        # Keep head payloads for adapter rules. Superseded rows with
        # no policy or active successor cannot affect pressure or proposals.
        rows = self.conn.execute("""
            SELECT * FROM amos_atoms WHERE deleted=0 AND (
                lifecycle_state IN ('active','proposed') OR (
                    lifecycle_state='superseded' AND (
                        ?=0 OR decay_policy<>'{}' OR type='procedure'
                        OR id IN (SELECT value FROM json_each(?))
                    )
                )
            ) ORDER BY updated_at DESC
        """, (int(require_policy), json.dumps(list(replacements))))
        for row in rows:
            if row["id"] in heads and row["lifecycle_state"] == "active":
                head = {"id": row["id"], "lifecycle_state": "active", "scope": json.loads(row["scope"])}
                if include_head_payloads:
                    head["payload"] = json.loads(row["payload"])
                yield head
            else:
                yield self.store._row_dict(row)
