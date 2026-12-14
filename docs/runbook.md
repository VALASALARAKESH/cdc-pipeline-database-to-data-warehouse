# CDC operations and recovery runbook

## Before cutover
- Inventory source keys, transaction dependencies, column mappings, sensitive fields and retention requirements. Verify connector log privileges, row format, full images, TLS and snapshot load in staging.
- Capture a consistent baseline, persist source boundary, catch up, reconcile at the same logical watermark and publish only after approval. Define source epochs and durable transaction identity.
- Exercise crash recovery before/after target commit, lost acknowledgement, partial staging, duplicate/conflicting payloads, large transactions, out-of-order END, deletes and schema changes. Verify writer fencing and single-writer ownership.

## Alerts and triage
| Alert | Response |
| --- | --- |
| Source lag or oldest binlog nearing purge | Check source and connector capacity, safely extend retention if logs still exist; throttle snapshots |
| Missing transaction rows | Hold commit frontier, inspect counts and partition offsets; replay from retained log/archive |
| Schema incompatibility | Stop affected consistency domain, keep raw data, approve mapping and target DDL, replay |
| Warehouse error | Roll back transaction, keep staged work, check ledger on retry; backoff and alert |
| Lost source position | Recover archive if complete; otherwise rebaseline with fresh boundary and reconciliation; disclose historical gap |
| Duplicate or conflicting identity | Stop and investigate identity/source epoch, never silently overwrite conflicting input |

## Reconciliation
Compare keyed source/target snapshots at aligned boundaries, counts, hashes with canonical encoding, nulls, exact monetary aggregates, deletion state and transaction ledger completeness. Record partition offsets, source position and schema version. Sampling is supplementary. Publish freshness and completeness status; hold the last known-good view if consistency is uncertain.

## Security and cost
Use least privilege, private network paths, TLS, secret management, encryption and masked analytical views. Set raw/history retention and controlled purge policies; deleted PII may need removal under applicable policy. Monitor per-table volume, checkpoint size, transaction buffer age, warehouse credits, archive bytes and replay cost. No credentials belong in Git.
