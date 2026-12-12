# Topic and Kafka key are decided by the service, never by the client

The target topic is mapped per message type in service configuration, and the Kafka key comes from a designated field of the message. Clients cannot choose where they write, so the service is not an open write proxy, and keying on a business field gives per-key ordering with an even spread over partitions.

## Considered Options

- **Client names topic and key per request**: lets any client write to any topic.
- **One fixed topic with a client-supplied key**: cannot separate message types.

## Consequences

Changing a message type's key field later repartitions history, so choose it carefully. Each new message type needs a topic mapping in config and a topic created in Kafka.
