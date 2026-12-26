# Design decisions and operations

## Business contract
The input is a batch of full order snapshots captured from a fictional order-management system. No real customers, employer data or production KPIs are included.

A retailer needs one trustworthy daily view of paid order value. An order may arrive multiple times, arrive late, move country/date in a corrected version, or be cancelled. Counting events instead of current states inflates the result. `version` is an upstream monotonic sequence for one order; event timestamp measures when a snapshot was emitted and is not an ordering tie-breaker. Each event ID and each `(order_id, version)` must identify an immutable normalized snapshot. Invalid rows are quarantined. Conflicting valid rows fail the batch rather than selecting an arbitrary winner. Status transitions are not enforced; the upstream system owns them. USD-only input prevents misleading totals across currencies. This is gross paid order value as of the latest accepted snapshots, not recognized accounting revenue or net payment settlement.

## Storage contract

| Delta table | Grain | Write pattern |
|---|---|---|
| `bronze` | batch ID + SHA-256 of exact raw text | Insert-only MERGE, stores raw text and multiplicity |
| `quarantine` | rejected Bronze identity | Insert-only MERGE with reasons |
| `order_events` | order ID + version | Insert-only MERGE, normalized payload hash |
| `orders_current` | order ID | Version-guarded MERGE with newest batch version |
| `daily_revenue` | day + country + currency | Atomic full-snapshot overwrite |
| `batch_audit` | batch ID | Upsert latest successful completion metrics |

A batch ID is immutable. A changed input under an existing ID is rejected via a multiset comparison. Exact raw duplicates retain their occurrence count; semantically identical payloads (including JSON ordering and accepted normalization) collapse in the ledger. Unknown JSON fields are ignored by the explicit schema. Currency, country and status are case-normalized, and identifier whitespace is trimmed; country validation is a two-letter pattern rather than an ISO membership lookup.

## Failure and replay
Each table write is a separate Delta transaction; there is no cross-table ACID transaction. If an execution fails after the Bronze, quarantine, ledger, or current-state write, rerun the same immutable input and batch ID before admitting the next batch. Replays restore downstream state without multiplying records and do not roll back a newer accepted version. Gold is replaced as one Delta snapshot after reconciliation; the audit row marks a successful run. A conflicting batch remains in Bronze for investigation; do not overwrite it. Send corrections as new source identity/version with a new batch ID. Monitor a failed job and investigate conflicting input before proceeding, since later successful batches do not automatically replay failed batches. Readers may see older Gold until the next successful run; audit totals describe the latest successful replay of that batch, not a historical snapshot of totals at its original arrival. This is not a distributed multi-writer system.

## Azure Databricks deployment model

```mermaid
flowchart LR
    A[Order source / immutable JSONL] --> L[ADLS Gen2 landing]
    L --> J[Azure Databricks job]
    J --> B[Bronze Delta]
    B --> Q[Quarantine Delta]
    B --> E[Silver immutable event history]
    E --> S[Silver current order state]
    S --> G[Gold daily revenue]
    G --> R[SQL / BI consumption]
    J --> M[Audit metrics / job logs]
```

The bundle describes a parameterized Python task on existing compute. Storage paths, existing cluster ID and job parameters are supplied externally; no secret, token, resource creation or scheduled job is included. The runtime needs authorization to read the landing path and read/write the dedicated ADLS Gen2 root. Prefer Unity Catalog external locations with an Azure managed identity/storage credential and least-privilege storage grants. An administrator should provision and verify the external location, access connector, and compatible compute policy. A path-based prototype can later be registered as external Delta tables for governed SQL consumption. Use a dedicated demo prefix; never point `--root` at an existing production dataset. No Azure service or Databricks workspace was deployed or benchmarked for this portfolio.

## Operational tradeoffs

- Bronze and Silver use per-batch merges; Gold rebuilds **only** the aggregate from the current-state snapshot. For a modest order-state table this favors correctness over optimizing early. At large volume, capture old and new impacted date/country keys and recompute just those groups with partitioned replacement or MERGE; benchmark file layout and skew before tuning.
- The ledger protects against conflicting historical event versions, not just conflicts against latest state. For high-volume history, use an appropriate clustering/layout and monitor join cost. `max_concurrent_runs=1` covers this job only; enforce a single writer to the root, including manual jobs.
- In production, add raw source manifest/checksum, explicit batch orchestration and a persisted run history, freshness thresholds, alerting, retention/security policies, Unity Catalog permissions, and replay/recovery drills. Quarantined text may contain sensitive fields in real data; here only synthetic data is used.
- Reconciliation uses integer cents and Decimal(38,0) totals; no binary floating point. The current-state business contract determines whether each order is included. It is not a payment ledger and does not model refunds, tax or FX.
