# Glossary

**Asset Hub Proxy**
The Java gRPC server that receives messages from clients over a stream and produces them to Kafka.
_Avoid_: bridge, gateway

**ATU**
The field device that reports data items (events and measurements) for an asset. Its data reaches the platform as JSON messages on the Source topic.
_Avoid_: sensor, device

**ATU Proxy**
The Java client that reads ATU data from the Source topic and sends it to the Asset Hub Proxy over gRPC streams, committing its read position only after the Asset Hub Proxy has acked a message.
_Avoid_: bridge, forwarder

**Source topic**
The Kafka topic, on the source cluster, that the ATU Proxy reads. Its messages are JSON.
_Avoid_: input topic, inbound topic

**Ack**
A response sent to the client on the stream confirming that Kafka durably accepted a specific message, or reporting that it did not (an error Ack).
_Avoid_: receipt, confirmation

**Message id**
A client-generated identifier carried by every message; it correlates a message with its Ack and lets consumers recognise duplicates caused by client retries.
_Avoid_: request id, dedup key

**Load client**
A real gRPC client built for load testing: it opens Ingest streams, sends messages with message ids and records every Ack.
_Avoid_: benchmark script, smoke client

**Sustainable rate**
The highest steady message rate at which every message is acked OK and p99 Ack latency stays within the agreed limit.
_Avoid_: max throughput, peak

**Source machine**
In a two-machine load test, the machine that runs the source cluster, the ATU Proxy and the Load client.
_Avoid_: client machine, machine A

**Target machine**
In a two-machine load test, the machine that runs the Asset Hub Proxy and the target cluster, the one that holds the target topic and the dead-letter topic.
_Avoid_: server machine, machine B

**Target cluster**
The Kafka cluster the Asset Hub Proxy writes to. It holds the target topic and the dead-letter topic, and is the Asset Hub cluster in the ATU Proxy's configuration.
_Avoid_: destination cluster
