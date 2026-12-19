# One gRPC stream per source partition, in read order

The ATU Proxy sends the records of each source partition over its own Ingest stream, in the order it read them, with its own in-flight limit and its own offset watermark. Streams share one channel. Order is therefore preserved per source partition end to end, and with the Source topic keyed by `assetUuid`, per asset.

## Considered Options

- **A shared pool of streams, records spread round-robin**: more parallelism per partition, but the order within a partition and the per-partition offset watermark are lost.
- **A single stream for everything**: simplest, but caps the whole service at one stream's rate and mixes partitions in one ack sequence.

## Consequences

- A partition's throughput is capped at one stream's rate (about 33,000 sustained and 43,000 at the ceiling on the development laptop). More throughput needs more source partitions, spread over more ATU Proxy instances of the same consumer group (at most one instance per partition).
- After a stream restart the un-acked records of that partition are resent in their original order, so an asset's records are never stored out of order by the Asset Hub Proxy's idempotent producer, though duplicates are possible.
