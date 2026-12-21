# Creating Kafka topics on Amazon MSK

| Field | Value |
|---|---|
| Audience | Developers and platform engineers who create or change topics on our MSK cluster |
| Status | Draft for review |
| Last checked | 2026-12-21 |
| Document owner | <name or team, to be assigned> |

**Goal:** every topic on the cluster is created the same way, with the settings that make the reliability rules hold (pages 01 and 02), defined in version control, and never by accident.
**How to read this page:** items marked *(check)* need to be confirmed against our AWS account, region and Kafka version. "Last checked" is the date the statements were last compared with their sources (listed at the end); it does not mean the open points have been settled.
**Companion pages:** [05 MSK production setup](05-msk-production-setup-3-brokers.md) (cluster configuration and the topic standard), [01 Producing reliably](01-reliable-kafka-producing.md), [04 Consuming for high throughput](04-high-throughput-kafka-consuming.md) (partition count).

## The rule in one paragraph

Create every topic **from code, through one agreed tool**, with **replication factor 3, `min.insync.replicas=2`, unclean leader election off, a deliberate partition count and an explicit retention**. Do not let clients create topics implicitly, do not create production topics by hand in the console, and do not manage the same topic with two different tools.

## 1. What every topic must state

The cluster configuration only supplies defaults (page 05, section 3), and the replication factor is fixed per topic when it is created. So each topic definition states:

| Setting | Value | Why |
|---|---|---|
| `replication.factor` | 3 | Page 01. Fixed at creation; changing it later is a different kind of operation (section 4). |
| `min.insync.replicas` | 2 | Page 01. Set it on the topic even if the cluster default is already 2. |
| `unclean.leader.election.enable` | false | MSK Standard brokers default to `true` (page 05). |
| Partition count | A deliberate number | From the consumer parallelism you need (page 04) and the cluster-wide limit (page 05, section 5). It can be increased later but never reduced, and increasing it changes where keyed records go. |
| Retention | `retention.ms` or `retention.bytes` | Consuming does not delete data; only retention does. With RF 3 each retained byte is stored three times. With tiered storage, `retention.ms` is mandatory and so is the local retention setting (page 05, section 3). |

## 2. The options on MSK

AWS provides **topic APIs** that work without a Kafka admin client. According to AWS, they are available at no extra cost, and they require:

- an MSK **Provisioned** cluster (not MSK Serverless),
- Apache Kafka **3.6.0 or later**,
- a cluster in the `ACTIVE` state,
- IAM permissions on the caller: `kafka-cluster:Connect` on the cluster, plus `kafka-cluster:CreateTopic` on the topic to create one (other operations need `DescribeTopic`, `AlterTopic`, `AlterTopicDynamicConfiguration` or `DeleteTopic`).

AWS adds that the topic API responses reflect data that is updated about once a minute, so wait a minute after a change before you read it back. The announcement of the APIs is from February 2026. *(check: whether our authentication method is supported.)*

| Option | Use it for | Points to watch |
|---|---|---|
| **AWS CloudFormation / CDK** (`AWS::MSK::Topic`) | The standard for topics in our own AWS stacks, next to the cluster definition. | `ReplicationFactor` and `PartitionCount` are required properties, so no topic is created by accident with a default. **Changing `ReplicationFactor` or `TopicName` makes CloudFormation replace the topic, that is delete and recreate it, and the data is lost.** Partition count and configs update in place. The `Configs` property is a single Base64-encoded string, which is hard to review: generate it in the pipeline, and review the source. |
| **AWS CLI / SDK** (`aws kafka create-topic`) | Scripts and pipelines that are not CloudFormation. | The same replication rules apply; always pass the replication factor and the configs explicitly. |
| **AWS console** | Looking at topics, ad-hoc checks, and non-production experiments. | Not reviewable and not repeatable: not for production topics. |
| **Kafka tools** (`kafka-topics.sh`, an `AdminClient`, or a declarative tool such as Jikkou) | Multi-cloud or tool-based setups, or when the topic APIs are not available for our cluster. | Needs network access to the brokers and IAM or other client authentication; use a client version that matches the cluster. |

This project describes its local topics as code with Jikkou specs (`infra/scripts/jikkou/topics-spec.yml`); the same principle applies on MSK, whichever tool you choose.

**Example with the AWS CLI** (from the AWS documentation):

```bash
aws kafka create-topic \
  --cluster-arn <cluster ARN> \
  --topic-name MyTopic \
  --partition-count 3 \
  --replication-factor 3
```

The call returns the topic ARN, the name and the status `CREATING`. Optional topic configurations (for example `min.insync.replicas`) are passed in the same call. *(check: the exact option for the configurations in the CLI version we use.)*

*(check: which option fits our deployment pipeline. If topics are managed by CloudFormation, confirm the Base64 `Configs` format and how drift is detected.)*

## 3. Rules for any option

1. **One tool per topic.** Mixing, for example, CloudFormation and a script on the same topic means each overwrites the other's changes.
2. **Topics are created before the application needs them.** The cluster setting `auto.create.topics.enable=false` (page 05) makes a producer fail on an unknown topic, which is intended.
3. **Review the definition, not the tool output.** The pull request shows the replication factor, minimum in-sync replicas, partitions and retention.
4. **Name topics deliberately** and record the owner. *(check: our naming convention and ownership rule.)*
5. **Create the dead-letter topic with the topic it belongs to** (page 02, section 5), with the same replication settings.
6. **Check what exists.** List and describe the topics (the `ListTopics` and `DescribeTopic` APIs, or `kafka-topics.sh --describe`) and verify replication factor, in-sync replicas and configuration. A topic with RF 1 or `min.insync.replicas=1` silently breaks the guarantee for its users.

## 4. Changing and deleting topics

- **Partition count:** can be increased, never reduced. Keyed records move to different partitions after an increase, so per-key ordering is broken across the change. Plan the count up front.
- **Replication factor:** do not change it in place on a topic that holds data. With CloudFormation, a change means delete and recreate (section 2). If a topic must go from another factor to 3, create a new topic and migrate. *(check: whether the `UpdateTopic` API can change the replication factor; AWS lists the permission but we did not verify the behaviour.)*
- **Configs (retention and so on):** can be changed in place. Lowering retention deletes data once the new limit applies.
- **Deleting a topic** deletes its data. Require a review and, for production topics, a backup or a confirmed source of truth elsewhere (Kafka is not a backup).

## 5. Checklist for creating a topic

- [ ] The topic is defined in version control and created by the agreed tool, not by hand.
- [ ] `replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`.
- [ ] The partition count is justified (consumer parallelism and the cluster limit).
- [ ] Retention is set explicitly (and local retention too if tiered storage is used).
- [ ] A dead-letter topic exists where consumers need one.
- [ ] An owner is named.
- [ ] After creation, the topic was described and the settings match.

## Sources

- Topic operations (APIs, requirements, IAM permissions): <https://docs.aws.amazon.com/msk/latest/developerguide/msk-topic-operations-information.html>
- Create topics in an Amazon MSK cluster (console, CLI, API): <https://docs.aws.amazon.com/msk/latest/developerguide/msk-create-topic.html>
- `AWS::MSK::Topic` CloudFormation resource: <https://docs.aws.amazon.com/AWSCloudFormation/latest/TemplateReference/aws-resource-msk-topic.html>

I read these pages directly. Not read: the update-topic and delete-topic pages; statements about changing and deleting topics are from general Kafka knowledge unless marked otherwise.

## Open points to settle before publishing

- Decide the standard tool for creating topics (CloudFormation, CLI in a pipeline, or a declarative Kafka tool).
- Define the naming convention and the owner field for topics.
- Confirm that the topic APIs work with our authentication method and region.
- Read the update-topic page to confirm what can be changed in place.
