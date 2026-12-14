# CDC Pipeline from Transactional Database to Data Warehouse

![Reference architecture](assets/architecture.png)

> Advanced system design case study with a runnable, standard-library Python/SQLite transaction replay prototype. The supplied architecture is preserved above. The refined design below is a proposal, not a deployed MySQL/Kafka/Flink/Snowflake pipeline or a performance benchmark.

## Problem statement

A production MySQL database currently exports entire tables nightly. Analysts receive data up to a day old, and extraction competes with transactional workloads. The goal is to replicate inserts, updates and deletes incrementally to Snowflake, maintain cross-table source transaction boundaries, and handle weekly schema changes while reducing source overhead.

| Requirement | Design target |
| --- | --- |
| Source tables | 1,000+ |
| Changes per day | 100 million+ |
| Peak throughput (reference diagram) | 50,000 changes/s |
| Freshness | Under five minutes from source commit to warehouse visibility under normal operating conditions |
| Consistency | Atomic application of each captured source transaction |
| Recovery | Replay without duplicate target effects; no silently discarded changes |
| Source safety | Measured, bounded CPU, I/O and replication overhead |

## Refined architecture

```mermaid
flowchart LR
  A[MySQL transactional tables] --> B[ROW binlog]
  B --> C[Debezium on Kafka Connect]
  C --> D[Kafka per-table event topics]
  C --> E[Ordered transaction metadata topic]
  C --> F[Schema history and schema changes]
  R[Avro schema registry] -. schema validation .-> D
  D --> G[Flink durable transaction assembly]
  E --> G
  F -. approved schema mapping .-> G
  D --> H[Immutable raw event archive]
  E --> H
  G --> I[Complete transaction staging]
  I --> J[Single ordered Snowflake apply coordinator]
  J --> K[Current-state tables]
  J --> L[Change history and applied ledger]
  K --> M[dbt analytical models]
  N[Airflow and monitoring] -. recovery and reconciliation .-> J
```

### Components

| Component | Responsibility |
| --- | --- |
| MySQL | Authoritative transactional source; row-format binlog |
| Debezium | Initial snapshot and log-based CDC; before/after images and transaction metadata |
| Kafka Connect | Connector lifecycle, source offsets, distributed worker failover |
| Kafka | Durable per-table events and separately ordered transaction control records |
| Avro / Schema Registry | Serialization and compatibility checks |
| Apache Flink | Durable transaction assembly, validation, buffering and backpressure |
| Object storage | Immutable event archive for long-range replay and audit |
| Snowflake | Staging, current state, change history and applied transaction ledger |
| dbt | Downstream analytical transformations, not source transaction coordination |
| Airflow | Backfill, reconciliation, operational workflows |
| Grafana / Prometheus / PagerDuty | Lag, failed transactions and alerting |

## 1. Capture and initial bootstrap

Enable MySQL row-based binlogging, full row images, a unique connector server ID, sufficient binlog retention and a dedicated TLS-enabled replication identity. Grant only the privileges needed for the chosen snapshot mode and source tables. Test on a replica or staging environment first. Log reading is less intrusive than repeated full scans but still consumes resources; snapshots may require locks and cause I/O pressure. Monitor source CPU, disk, replication lag and query latency.

A consistent initial snapshot records a log boundary and emits existing rows (`op=r`). The consumer builds baseline tables and catches up from the recorded source position. Do not publish the initial warehouse state until snapshot completeness and catch-up have been verified. Snapshot records are not ordinary committed transaction groups; handle them in a separate bootstrap path. For very large tables, evaluate Debezium incremental snapshots with chunk watermarks and collision handling. Never assume a fixed lock duration. Maintain sufficient log retention until the snapshot and catch-up finish.

`config/debezium-mysql.example.json` is a template for two demonstration tables. Supply your endpoints and enable the Kafka Connect file config provider for the password reference. Install compatible Debezium and Avro converter plugins, configure TLS and broker/registry authentication (not included), and provision the internal schema history topic with its required durable retention. MySQL connector log reading is single-task; scaling Connect workers improves resilience, not the throughput of an individual binlog reader. Splitting capture into multiple connectors can break the transaction grouping scope; keep related tables in the same source capture domain.

## 2. CDC event contracts and Kafka

Use a topic per table, keyed by the complete stable primary key, including composite keys where present. Kafka preserves order within a partition, not across topics. Keep key serialization and partition routing stable. A primary-key update may result in a delete of the old key and insert of the new key. Delete envelopes have `before` data and a null `after`; subsequent Kafka tombstones are compaction markers and must not be billed as additional changes or mistaken for missing data. Typical operations: `c` create, `u` update, `d` delete, `r` snapshot read.

The `examples/*-event.json` files are illustrative decoded envelopes, not literal Avro wire messages; source coordinates and transaction IDs are synthetic. A production identity includes source identity/epoch and stable log position plus row ordinal (or equivalent verified transaction identity). Never use ingestion wall-clock time as the only ordering key.

The authoritative CDC topics use time/size-based retention with a durable raw archive; optional derived current-state topics can use compaction. Compaction can remove intermediate changes and eventually tombstones, so it is unsuitable as the only audit log or source for complete transaction replay. Store raw control records, schema versions, source coordinates and offsets with the data. An optional compacted view can bootstrap latest state subject to tombstone and retention semantics; it cannot reconstruct all historical operations.

## 3. Transaction-aware processing

Enable `provide.transaction.metadata=true`. Debezium emits transaction boundaries and enriches row events with transaction identifiers and ordering information. END contains event counts. END may reach the consumer before some table events because the topics are independently partitioned. A transaction is ready only after the END and all expected distinct row events have arrived. Validate total order and per-table counts, ignore tombstones for row counts, and account for connector filters. Do not assume an END by itself proves completeness.

```mermaid
sequenceDiagram
  participant M as MySQL
  participant K as Kafka topics
  participant F as Transaction assembler
  participant W as Snowflake
  M->>K: Commit order and user changes
  K->>F: END(tx, count=2)
  K->>F: orders row (ordinal 2)
  Note over F: Wait for missing ordinal 1
  K->>F: users row (ordinal 1)
  F->>W: BEGIN; apply users and orders
  F->>W: Insert history and applied ledger; COMMIT
  W-->>F: Durable success
  Note over F: Acknowledge or checkpoint safely
```

Maintain a source-ordered commit frontier. A later complete transaction must not overtake an earlier unresolved one where source consistency is required. For the demo, one ordered control topic is assumed and a normalizer assigns contiguous, durable commit sequence numbers to nonempty captured transactions. In production the mapping must be reproducible from the source/control ordering, handle restarts and failover epochs, and be persisted before downstream application. Do not assume the transaction ID is a globally sortable sequence. Keep all participating source tables inside the capture scope; consistency cannot cover tables that were excluded.

Use Flink keyed state by transaction identity to gather events across partitions, deduplicate by stable ordinal, track expected counts, and spill large state to durable storage. Keep the commit frontier in a coordinated durable layer. Checkpoint state and source positions; control transaction sizes, memory, backpressure and recovery. A timeout is an alert, not evidence of rollback. Preserve incomplete data, pause the affected ordered stream, investigate source/Kafka lag and recover from the archive. A real implementation also needs limits and a recovery path for very large transactions; never split a required atomic transaction across target commits just to satisfy a latency objective.

Transaction metadata grouping is not the transactional outbox pattern. An outbox is an application-written event table committed alongside business changes, useful for domain events but not required to replicate arbitrary database row changes.

## 4. Warehouse apply and exactly-once effects

Persist validated ready transactions before applying them. A single writer for this source consistency domain processes the verified commit frontier. Within one Snowflake session and explicit transaction, run table-specific MERGE statements, append all original changes to the audit history, and insert a transaction ledger record. Commit only after every statement succeeds; otherwise roll back. If acknowledgement is lost after commit, retry checks the ledger and skips the already applied transaction. Acknowledge transport only after durable storage of pending work or a successful target commit, depending on the adapter's contract. Retain replay inputs and dedup identities for the entire supported recovery horizon.

`sql/snowflake_apply_example.sql` is an illustrative two-table SQL template, not an automated sink. It assumes validated complete staged transactions and one writer, and collapses multiple changes to a row to its final ordinal for the current table while preserving each event in history. Standard Snowflake table primary keys are generally informational, so the single-writer/ownership design is essential. On writer failover fence the old writer before handing off. DDL belongs outside the transaction because it may implicitly commit. A single MERGE cannot update several independent target tables. Avoid nondeterministic MERGE by selecting a unique source row per target key and retaining the error protection. Store source sequence/version alongside target rows; retain soft-deleted rows or a separate deletion-version ledger to prevent stale replay from resurrecting them.

Flink checkpointing and Kafka idempotent producers alone do not prove exactly-once delivery to Snowflake. The target objective is exactly-once *effects* under declared source identity, retention, ordering, durable checkpoint and single-writer assumptions. Test crashes before commit, during commit, after commit before acknowledgement, and during replay. For cross-table analytics, a single statement sees a consistent committed state; multi-query reports may need a pinned published batch or snapshot. Derived dbt models require a separate publication strategy if consumers need simultaneous model refreshes.

## 5. Schema evolution

Use registry compatibility checks per subject, preferably BACKWARD_TRANSITIVE when long replay history is required and schemas support it. A nullable added field with an appropriate default is often compatible; this does not automatically migrate warehouse tables or application logic. Keep versioned mapping rules, test old and new payloads, and deploy target DDL before allowing the corresponding events to advance the commit frontier.

| Change | Strategy |
| --- | --- |
| Add nullable column | Expand target schema; deploy compatible reader and default handling |
| Widen numeric type | Check Avro compatibility, target range/precision, sample data and downstream expectations |
| Narrow/incompatible type | Quarantine schema version; explicit transformation and validation |
| Rename column | Expand/contract with explicit old-to-new mapping, optional dual-write, consumer migration; aliases only when verified |
| Drop column | Deprecate first; retain historical semantics and replay support |
| Primary-key change | Planned rekey/rebootstrap and cutover, not a transparent schema change |

Separate registry schemas from Debezium's internal schema history. Registry compatibility is not a guarantee that semantic changes are correct. Stop the ordered apply frontier if a required table has an incompatible schema; do not silently skip it and expose half a transaction.

## 6. Keyless tables and deletes

Prefer an application-owned stable PK or verified unique immutable key; adding a surrogate key to a large live table needs a separately tested migration plan. If a table has no reliable key, do not claim row-level upsert correctness: use append-only capture when valid, or a periodic consistent replacement snapshot. Preserve delete history for audit, define legal deletion and retention policies, and apply masking and role-based access. Raw before-images can contain sensitive information.

## 7. Capacity and latency planning

100M / 86,400 = approximately 1,157 changes/s average. At an assumed 1 KB encoded record, that is about 100 GB/day before compression, replication, metadata and indexing. At 50K/s peak, the payload is about 50 MB/s; 30-second sustained peak corresponds to 1.5M events. With an illustrative seven-day retention, raw logical storage is 700 GB at average volume, or 2.1 TB with three replicas before overhead. Peak duration, skew, transaction size and actual event bytes must be measured. Do not blindly allocate 30 partitions to each of 1,000 tables; use table throughput, broker overhead, consumer parallelism and partition skew to size. Increase partitions with a controlled ordering migration. A single ordered source writer may be the bottleneck; benchmark batching adjacent complete transactions in one commit, while preserving per-source commit order. Separate independent source consistency domains only when safe.

Illustrative latency budget (not measured): capture 15s, transport 10s, assembly and batch wait 60s, warehouse commit 150s, margin 65s = 300s. Measure p95/p99 commit-to-visible delay, transaction completeness, backlog age, source lag and oldest blocked transaction. Alert before five minutes; huge transactions, outages and schema changes can breach the target.

## 8. Recovery and monitoring

See [operations runbook](docs/runbook.md). Distinguish a captured-but-not-applied backlog from a lost source log position. Increasing retention after a purge does not recover lost logs. If neither logs nor the archive can fill a gap, block publication, rebaseline affected consistency domains using a verified snapshot boundary, reconcile deletes and counts, and disclose unrecoverable history. Do not reset offsets blindly. Validate against a consistent source watermark, not two live counts at different instants.

## 9. Run the local demonstration

Python 3.10+; standard library only. From repository root:

```bash
python -m unittest discover -s tests -v
python -m src.replay examples/events.jsonl
python -m src.replay examples/events.jsonl --db demo.db
python -m src.replay examples/events.jsonl --db demo.db
```

The final two commands illustrate persisted idempotent replay. Use a fresh database for a new independent sequence. The normalized JSONL fixture deliberately includes END before row messages, a duplicate event and a later transaction arriving early. SQLite persists the inbox, applies ordered transactions atomically to current state plus history and ledger, and leaves incomplete groups pending. The demonstration is single-writer and assumes a prevalidated normalized source stream; it is not an Avro decoder, a Debezium connector, a Kafka offset manager or a distributed Flink implementation. Pending records are retained for replay validation in this small prototype; production requires bounded retention, spill, checkpoints, archival and recovery policies.

Expected result: 3 applied transactions, 4 history events, user 101 in Pune and order 501 soft-deleted. The synthetic amount is stored as a decimal string. See [replay output](examples/replay-output.json) and [validation report](docs/validation.md).

## 10. Repository layout

```
assets/architecture.png             Original reference diagram
config/debezium-mysql.example.json  Connector template
config/topics.example.json          Topic policy examples
examples/                           Decoded envelopes, normalized replay input/output
src/replay.py                       Runnable SQLite prototype
sql/mysql_source_demo.sql           Disposable source setup
sql/snowflake_apply_example.sql      Warehouse transaction template
tests/test_replay.py                Local fault and replay tests
docs/                               Operations and validation
```

## 11. Production readiness and interview discussion

Before deploying: provision secure MySQL/Kafka/Connect/Flink/Snowflake environments, confirm source permissions and versions, build the normalization and transaction assembly adapter, implement durable writer fencing and offset recovery, run failure and large-transaction tests, test schema changes and bootstrap, measure source overhead, and establish an agreed recovery/latency SLO. The reference drawing shows compacted topics, direct MERGE and SCD2; the refined design adds a retained event log and explicit transaction ledger. Historical before/after events are captured in the demo; a full SCD2 modeling layer is optional and not implemented.

**Interview takeaway:** CDC captures change; Kafka transports change; a transaction-aware apply protocol preserves business consistency. Exactly-once effects require the whole path to participate, not merely a connector or a MERGE statement.

## References and attribution

- Supplied CDC Pipeline from Transactional Database to Data Warehouse scenario, walkthrough and architecture image (reference learning material). Confirm redistribution rights before publishing; no license is assumed for third-party material.
- [Debezium MySQL connector](https://debezium.io/documentation/reference/stable/connectors/mysql.html)
- [Apache Kafka design and log compaction](https://kafka.apache.org/design/)
- [Schema Registry compatibility](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
- [Flink fault tolerance](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/)
- [Snowflake transactions](https://docs.snowflake.com/en/sql-reference/transactions)
- [Snowflake MERGE](https://docs.snowflake.com/en/sql-reference/sql/merge)
