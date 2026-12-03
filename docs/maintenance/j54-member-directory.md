# J54 Member Directory Storage Lifecycle

## Current Page Lifetime

The directory publishes immutable pages by writing a complete generation and then comparing and
setting the single directory root. A page identity contains the table group, monotonically
increasing generation, random generation ID, and page index. Each generation is bounded to 4,096
members and 64 pages. These bounds apply to one published generation; they do not bound the number
of generations retained in the HBase system table.

Replacing the root makes older pages logically unreachable to new readers. Expiry and binding
revocation also make a root fail closed. None of these events physically removes page records.
Page rows, including pages from a CAS-losing publisher, remain in the system table. The system
record family uses `FOREVER` TTL, and the member-directory store currently has no page-retirement
operation.

## Why J54.4 Does Not Delete Pages Online

The writer creates pages before publishing the root. A publisher can still be creating a candidate
generation while another publisher advances the root. Deleting a generation based only on a root
read could race with that writer. A reader can also retain an older root while it is reading its
pages. Deleting those pages can turn a valid in-flight read into a missing-page failure.

The root CAS therefore controls visibility, not page retirement. A wall-clock TTL is not a
retirement fence: the directory has no durable maximum reader lifetime or cross-instance reader
drain proof. J54.4 does not add TTLs, delete markers, or best-effort deletes that would claim more
than the current fencing protocol proves.

## Growth and Reclamation Boundary

Persistent growth is proportional to the number of directory publications and the number of pages
per generation. It is not bounded by the 64-page generation limit. This is a known limitation of
the J54.4 delivery and must be included in storage-growth reporting; an expired or unreachable
generation must not be reported as physically reclaimed.

## Restore-Root Format Compatibility

The restore-root writer uses format v5 and records the fixed set of system-record types by stable
ID, including `MEMBER_DIRECTORY_ROOT=33` and `MEMBER_DIRECTORY_PAGE=34`. New readers also accept the
fixed v4 25-type ordinal mapping. A v4-only reader rejects a v5 root by its format header; an
operation that has persisted a v5 root must be resumed with a v5-capable admin importer. The
importer writes to a caller-owned fresh target after all import streams complete, reads the root
back for verification, and does not switch the active binding. Do not downgrade the importer while
resuming such an operation. Adding a record type requires a new numbered format with a fixed
coverage set and explicit support for the required older readers.

Physical reclamation belongs to the fenced physical-table-generation rebuild defined by the M5
maintenance design. J53/J57 work that performs such a rebuild must explicitly account for
`MEMBER_DIRECTORY_ROOT` and `MEMBER_DIRECTORY_PAGE`: either preserve the verified current root and
its complete page set, or rebuild the directory from the retained active binding fences. It must
exclude orphan generations, prove that old readers and writers cannot access the new table, and
include directory rows in per-domain retained/reclaimed byte and growth-rate reporting. The existing
plan for generation rebuild does not by itself prove that this record domain has been handled.

Until a task supplies that fence and closure evidence, retain the pages for the physical table's
lifetime. Do not infer physical reclamation from the root changing, a binding expiring, or a
directory read returning `UNAVAILABLE`.
