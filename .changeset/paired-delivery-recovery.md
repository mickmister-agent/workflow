---
'@tanstack/workflow-runtime': minor
'@tanstack/workflow-store-drizzle-postgres': minor
---

Coordinate crash-safe retained delivery recovery with generation-fenced runtime
lease lifecycle and PG store writes. Align the optional exported Drizzle tables
with the recovery schema and document the package-owned migration sequence.

Apply PG migration 0002_delivery_recovery after 0000 and 0001 before starting the
matching runtime/store pair. Drain and stop old workers first; mixed old runtime
workers and the new PG store are not supported. Existing identity-only receipts
remain legacy duplicate tombstones: lost legacy payloads cannot be reconstructed
and require explicit reconciliation before rollout. See the PG store's
DELIVERY_RECOVERY.md for recovery guarantees and rollout limits.

This is a coordinated minor release intent because deployment requires application
action, not an independently backward-compatible additive patch. This changeset
is unreleased source preparation only; it does not apply versions or authorize
publication.
