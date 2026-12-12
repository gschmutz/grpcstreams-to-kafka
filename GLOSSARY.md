# Glossary

**Ingest Service**
The Java gRPC server that receives messages from clients over a stream and produces them to Kafka.
_Avoid_: bridge, gateway

**Ack**
A response sent to the client on the stream confirming that Kafka durably accepted a specific message, or reporting that it did not (an error Ack).
_Avoid_: receipt, confirmation

**Message id**
A client-generated identifier carried by every message; it correlates a message with its Ack and lets consumers recognise duplicates caused by client retries.
_Avoid_: request id, dedup key
