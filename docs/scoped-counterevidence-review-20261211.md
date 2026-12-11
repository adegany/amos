# Scoped counterevidence review, December 11, 2026

## Decision

Keep this change available for scoped evaluation. It fixes a reproducible omission of a visible correction. Evidence from the current deployment supports correct scope handling and bounded read latency. Measuring the production effect on contradiction recall requires inquiries with independently verified, linked counterevidence.

## Traversal

The previous pilot at `2f3c224` sorted contradictions, corrections and supersessions ahead of other mandatory relations. The bounded database result could still fill with retired links. Within that result, the compiler spent its resident edge allowance before checking both endpoints' visibility. One inaccessible neighbor could displace a visible correction.

The revised scoped lookup excludes inactive edges before the SQL limit and checks scope, lifecycle, requester and target processor for both endpoints before assigning resident and continuation slots. A per-request cache avoids repeated endpoint reads. The fetch and expansion ceilings still bound work. When hidden neighbors fill the search horizon, the response continues to mark the neighborhood truncated. Missing evidence remains unknown.

## Independent checks

| Check | Previous pilot | Revised traversal |
| --- | --- | --- |
| Controlled graph, one resident edge and one continuation slot, eight retired edges and a foreign neighbor ahead of the current correction | Root only | Root and current correction |
| Six inaccessible active edges before a late correction beyond the bounded fetch | — | Root plus explicit truncation, zero hidden identifiers |
| Foreign or retired identifiers exposed by that frame | 0 | 0 |
| Frames reporting the controlled neighborhood truncated | 1 of 1 | 1 of 1 |
| Six current initiative heads, each read twice | 12 of 12 returned | 12 of 12 returned |
| Two absent scoped references, each read twice | 4 of 4 empty with an explicit unknown | 4 of 4 empty with an explicit unknown |
| Two historical reviews, each read twice | 5 and 2 source atoms respectively | 5 and 2 source atoms respectively |
| Read latency over the 20 requests per build, median / nearest-rank p95 / maximum | 58 / 100 / 115 ms | 65 / 98 / 98 ms |
| Seven-second deadline misses | 0 | 0 |

The probes used two concurrent readers on separate read-only connections to the deployment database. Each build ran two rounds in previous, revised, revised, previous order. Read-side learning and policy writes were disabled. These are local sample timings under shared host load.

The inventory contained 186,233 relationships. The active counterevidence relation population consisted of 3,509 `rel:supersedes` links. All connected goal versions. None of the linked pairs was eligible for operational recall. A later read-only transaction found 3,505 active supersession links in the changing store. Every target carried the lifecycle state `superseded`. There were zero active `rel:contradicts` and `rel:corrected_by` links in this inventory. The controlled graph therefore supplies the positive test. Real historical access, exact membership and missing-source behavior have independent coverage.

## Follow-up

Capture a real correction with both original and correcting observations, a reviewed relation, an authorized reader and the expected visible endpoint. Check inclusion, cross-scope exclusion, truncation and latency on that same inquiry before enabling broader discovery. A low executive confidence score alone provides no grounds for writing a contradiction edge.

The full AMOS suite passed all 302 tests. The targeted regression lives in `tests/test_reasoning_frames.py`.
