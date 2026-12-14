# Local validation

Executed `python -m unittest discover -s tests -v`: all seven tests passed (END before rows, missing earlier transaction, duplicate replay, conflicting replay, rollback, soft deletion, restart recovery).

Executed `python -m src.replay examples/events.jsonl`: three committed transactions and four distinct historical row changes; user 101 city Pune; order 501 soft-deleted. Output is saved in examples/replay-output.json. All data is synthetic.

Not tested: live MySQL binlog capture, Kafka/Connect/Avro serialization, Flink checkpoint integration, Snowflake SQL execution, throughput, source impact and production SLA. Configs and warehouse SQL are templates, not deployment automation. The prototype uses normalized transaction sequences, not a raw Debezium event parser.
