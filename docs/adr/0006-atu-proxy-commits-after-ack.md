# The ATU Proxy commits a source offset only after an OK Ack or a confirmed dead-letter write

The ATU Proxy reads the Source topic and forwards each record to the Asset Hub Proxy. It commits a source partition's offset only up to the point below which every record is either acked OK by the Asset Hub Proxy (which acks only after Kafka stored it, ADR 0001) or confirmed written to the dead-letter topic. The chain stays at-least-once end to end: a crash or rebalance re-reads un-acked records and duplicates reach `ingest-events`. The message id is derived from the source coordinates (`<cluster>/<topic>/<partition>/<offset>`), so a re-read record carries the same id and consumers can drop it (ADR 0004).

Records that can never succeed (JSON that cannot be parsed or lacks a required field, or an `INVALID_REQUEST` Ack) go to the dead-letter topic `atu-data.dlq` on the Asset Hub cluster, with the original bytes and the source coordinates and error as headers. Transient failures (a broken stream, `KAFKA_ERROR`) are retried without limit and never dead-lettered, so an outage cannot turn into data loss.

## Considered Options

- **Auto-commit or commit on receipt**: loses records that were read but not yet stored.
- **Skip and log bad records**: loses data silently.
- **Stop on the first bad record**: one bad message halts the partition.
- **Random message ids**: a re-read record could not be recognised as a duplicate.

## Consequences

- Duplicates are possible after a crash or rebalance; the guarantee is at-least-once, not exactly-once.
- The ATU Proxy needs a small producer to the Asset Hub cluster for the dead-letter topic, and someone must watch that topic.
- Ids are tied to the source cluster name and offsets; recreating the Source topic reuses ids.
