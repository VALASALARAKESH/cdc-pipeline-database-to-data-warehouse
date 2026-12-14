-- Illustrative Snowflake SQL. Execute DDL outside the apply transaction.
-- Assumes one writer, immutable ready batches, complete source transactions,
-- normalized commit_seq, unique event ordinal, and prevalidated payloads.
CREATE TABLE IF NOT EXISTS cdc_ready (
 tx_id VARCHAR, commit_seq NUMBER, event_ord NUMBER, table_name VARCHAR,
 row_id NUMBER, op VARCHAR, before_image VARIANT, after_image VARIANT);
CREATE TABLE IF NOT EXISTS users_current (id NUMBER, payload VARIANT, is_deleted BOOLEAN, commit_seq NUMBER);
CREATE TABLE IF NOT EXISTS orders_current (id NUMBER, payload VARIANT, is_deleted BOOLEAN, commit_seq NUMBER);
CREATE TABLE IF NOT EXISTS cdc_applied (tx_id VARCHAR, commit_seq NUMBER, applied_at TIMESTAMP_LTZ);
CREATE TABLE IF NOT EXISTS cdc_history LIKE cdc_ready;
-- Run following block only after coordinator verifies counts, order, schema, and tx identity.
-- Bind the actual transaction ID; example only. Check ledger under single-writer ownership.
SET tx = 'tx-1';
SELECT * FROM cdc_applied WHERE tx_id=$tx; -- If present, skip entire block and acknowledge.
ALTER SESSION SET ERROR_ON_NONDETERMINISTIC_MERGE=TRUE;
BEGIN TRANSACTION;
MERGE INTO users_current t USING (
 SELECT row_id, op, IFF(op='d',before_image,after_image) AS payload, commit_seq
 FROM cdc_ready WHERE tx_id=$tx AND table_name='users'
 QUALIFY ROW_NUMBER() OVER(PARTITION BY row_id ORDER BY event_ord DESC)=1
) s ON t.id=s.row_id
WHEN MATCHED AND s.commit_seq>t.commit_seq THEN UPDATE SET
 payload=s.payload, is_deleted=(s.op='d'), commit_seq=s.commit_seq
WHEN NOT MATCHED THEN INSERT(id,payload,is_deleted,commit_seq)
 VALUES(s.row_id,s.payload,s.op='d',s.commit_seq);
MERGE INTO orders_current t USING (
 SELECT row_id, op, IFF(op='d',before_image,after_image) AS payload, commit_seq
 FROM cdc_ready WHERE tx_id=$tx AND table_name='orders'
 QUALIFY ROW_NUMBER() OVER(PARTITION BY row_id ORDER BY event_ord DESC)=1
) s ON t.id=s.row_id
WHEN MATCHED AND s.commit_seq>t.commit_seq THEN UPDATE SET
 payload=s.payload, is_deleted=(s.op='d'), commit_seq=s.commit_seq
WHEN NOT MATCHED THEN INSERT(id,payload,is_deleted,commit_seq)
 VALUES(s.row_id,s.payload,s.op='d',s.commit_seq);
INSERT INTO cdc_history SELECT * FROM cdc_ready WHERE tx_id=$tx;
INSERT INTO cdc_applied SELECT tx_id,commit_seq,CURRENT_TIMESTAMP()
 FROM cdc_ready WHERE tx_id=$tx GROUP BY tx_id,commit_seq;
COMMIT;
-- Application must ROLLBACK on any statement error; never continue to COMMIT.
-- Acknowledge Kafka/checkpoint only after durable commit; retry checks ledger.
-- Snowflake standard-table uniqueness constraints are not enforced: single writer is mandatory here.
