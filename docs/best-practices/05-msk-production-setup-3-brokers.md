# Production setup of an Amazon MSK cluster with 3 brokers

| Field          | Value                                                                                                                           |
| -------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| Audience       | - Platform engineers who create or operate our Amazon MSK cluster <br>- developers who want to know what the cluster guarantees |
| Status         | Draft for review                                                                                                                |
| Last checked   | 2026-12-21                                                                                                                      |
| Document owner | <name or team, to be assigned>                                                                                                  |

**Goal:** a three-broker MSK cluster whose settings make the producer and consumer rules on pages 01 to 04 actually hold: no acknowledged write is lost when one broker or one Availability Zone fails, and clients keep working during patching.

## The rule in one paragraph

Run **3 brokers in 3 Availability Zones (one per zone)**, create every topic with **replication factor 3 and `min.insync.replicas=2`**, **turn unclean leader election off** (on standard MSK brokers it is on by default), switch **automatic topic creation off**, keep **CPU below 60 %** and **disk below 85 %**, use TLS and authentication, and **test a broker restart under load** before go-live. 

## 1. What a 3-broker cluster means in practice

With 3 brokers, replication factor 3 and `min.insync.replicas=2`, every partition has one replica on **every** broker. That has consequences that are easy to miss (our reasoning from the rules, not an AWS quote):

![Producers and consumers connect to three brokers in three Availability Zones, each holding a replica of every partition](diagrams/05-msk-cluster.png)

*Figure 1: one broker per Availability Zone, and every broker holds a replica of every partition.*

| Consequence | Why it matters |
|---|---|
| **One broker down, writes continue** | The in-sync set drops from 3 to 2, which still meets `min.insync.replicas=2`. This is what rolling patches and a single failure look like. |
| **Two brokers down, writes are rejected** | Producers get `NotEnoughReplicas` (intended, page 01, section 2), so a second problem during maintenance means a write outage. Do not combine planned work with a known fault. |
| **A failed broker has nowhere to re-replicate to** | With exactly 3 brokers and RF 3 there is no spare broker, so the cluster runs at 2 replicas until the broker returns or MSK replaces it. Do not plan changes in that window. |
| **Every broker takes in all the write traffic** | Each broker holds every partition: it receives producer data directly for the third it leads, and the same data from the other brokers for the rest. Incoming volume per broker therefore equals the total producer volume, so three brokers give resilience, not write capacity. For more capacity use a bigger broker size, or add brokers and move partitions (with RF 3 on 6 brokers each holds half of the data). |
| **The partition limit is a cluster limit** | AWS's recommended maximum of partitions per broker (for example 1,000 on `m7g.large`) counts leader and follower replicas. With RF 3 on 3 brokers every broker holds every partition, so that figure is the maximum for all topics together (section 5). |
| **Losing one broker moves leader work to two** | Survivors still receive and store all the data. What grows is leader work: each now leads 1/2 of the partitions instead of 1/3, so 50 % more producer requests and consumer reads, while replication traffic to followers shrinks. Overall CPU rises by less than 50 % (section 5). |

One broker per Availability Zone also means that the loss of a whole zone looks like a single broker failure to the cluster, and the cluster stays writable.

## 2. Broker type: we use Standard brokers

**Decision (2026-12-21):** our cluster uses **MSK Provisioned Standard brokers**.

With Standard brokers **we** configure and monitor the settings that make the guarantees hold, because the defaults are not enough: the replication-factor default applies only to automatically created topics (set it per topic, section 4), `min.insync.replicas` should be set explicitly, and `unclean.leader.election.enable` defaults to **true** and must be changed (section 3). We also choose the storage size and manage its growth, and size by instance size, partitions and disk (AWS sizing spreadsheet plus our own load test, section 5). Standard brokers allow a custom MSK configuration and tiered storage (optional).

AWS also offers **Express brokers**, which fix replication factor 3, `min.insync.replicas=2` and unclean leader election off, and size by throughput per broker. We do not use them; we will revisit this decision only if the operating effort of Standard brokers becomes a problem.

### Kafka version and metadata mode: latest supported version, KRaft

**Decision (2026-12-21):** the cluster runs the **latest Kafka version MSK supports, currently 4.2.x, in KRaft mode** (Kafka's own metadata quorum instead of ZooKeeper).

What the AWS documentation says, and what follows:

| Fact (AWS) | Consequence for us |
|---|---|
| MSK supports 4.2.x since 2026-07-15 on Standard and Express brokers. Kafka 4.0 and later no longer use ZooKeeper, so a 4.x cluster is a KRaft cluster. | No ZooKeeper to operate. KRaft controllers are included at no extra cost and managed by MSK. *(check: the exact version string for the API or CloudFormation.)* |
| AWS marks **3.9.x as "Recommended"** (the last version with ZooKeeper and KRaft, extended support for at least two years). 4.2.x is not marked. **AWS does not say why** on the pages we read. | We choose the newest version on purpose. *(check: ask the AWS account team why 3.9.x is recommended.)* It is the youngest: read the 4.1 and 4.2 release notes and run the tests in section 9 on the exact version. |
| A cluster past its **end-of-support date is upgraded automatically** to the recommended version, at any time, without notice; new clusters on such versions are phased out. Versions get about 12 months of community support. | Plan an upgrade at least yearly and track end-of-support dates; 4.2.x has none published yet. |
| **Downgrades are not supported.** | Upgrade pre-production first; upgrade production only after the clients are tested. |
| Kafka 4.0 requires Java 17 for brokers and tools. | Admin tools and all applications need Java 17 or later. |
| KRaft allows 60 brokers per cluster (ZooKeeper 30); partitions per broker are the same. | More room to scale out (section 8). |
| Kafka 4.0 made the new consumer rebalance protocol generally available; 4.1 enables Eligible Leader Replicas (ELR) by default. | Clients can use `group.protocol=consumer`. ELR does not replace `min.insync.replicas` and `unclean.leader.election.enable=false`. |

## 3. Cluster configuration (Standard brokers)

An MSK cluster is created with a default configuration unless you attach your own. For a production cluster, attach a custom one. The AWS default table gives these values for a 3-AZ cluster without tiered storage:

| Property | AWS default | What we want |
|---|---|---|
| `auto.create.topics.enable` | false | **false.** Topics are created deliberately, with the right settings (section 4). |
| `default.replication.factor` | 3 (3 AZs) | 3 |
| `min.insync.replicas` | 2 (3 AZs) | 2. Set it explicitly so the intent is visible. |
| `unclean.leader.election.enable` | **true** | **false.** With `true`, a replica that is not in sync can become leader after a failure, and acknowledged records can disappear. This overrides the protection from page 01. |
| `allow.everyone.if.no.acl.found` | **true** | **false** if you use ACLs for authorization. With `true`, a resource without an ACL is open to everyone. |
| `num.partitions` | 1 | A deliberate value or stay at 1; topics should state their partition count anyway. |
| `replica.lag.time.max.ms` | 30000 | Leave at the default. A follower that has not caught up for 30 s leaves the in-sync set. |
| `num.io.threads` / `num.network.threads` | 8 / 5 | Leave the defaults on small sizes; on m5, m7g or m8g 4xlarge and larger AWS recommends higher values (section 5). |

Also recommended by AWS: set `num.recovery.threads.per.data.dir` to the number of CPU cores, because after an unclean shutdown Kafka recovers each log directory with one thread by default, which can take hours with thousands of partitions.

**Notes:**

- **The cluster configuration is a default, not a guarantee.** A topic can override `min.insync.replicas`, and the replication factor is fixed per topic at creation. Section 4 makes the standard stick.
- Applying a changed configuration can restart brokers one at a time: do it outside peak hours and watch section 6. *(check: confirm in the AWS documentation for our version, and whether `unclean.leader.election.enable` applies without a restart.)*
- Do not set `allow.everyone.if.no.acl.found=false` before the ACLs for all clients exist; otherwise your own applications lose access.
- The defaults above come from the AWS default-configuration page, which is not tied to one Kafka version. After creating the cluster, **read the effective values** (for example `kafka-configs.sh --describe --all --entity-type brokers`) and confirm `min.insync.replicas`, `unclean.leader.election.enable` and `auto.create.topics.enable` for 4.2.x.

### Optional: tiered storage for long retention

**Decision (2026-12-21):** we will not configure tiered storage for now as we plan for data retention of a week.

Tiered storage does not change the durability rules; it changes **where old data lives and what it costs**. Data stays on the brokers' disks until the local retention limit, then MSK moves it to a cheaper tier that you do not provision. Old data is read through the normal Kafka APIs.

**When it makes sense**

- You need **long retention** (weeks or more, for example to replay history) and broker disks would be expensive: with RF 3 on 3 brokers each disk holds all retained data (section 5), so the cost triples. Tiered data is not replicated across broker disks, and partitions rebalance faster.
- You want a **longer safety buffer** for consumers that fall far behind.

**When to skip it:** retention of a few days is enough. The cluster stays simpler, and none of the constraints below apply.

**What it requires and what it limits** (all from the AWS documentation):

| Item | Detail |
|---|---|
| Scope | MSK Provisioned **Standard** brokers (our choice) |
| Versions and sizes | Cluster on Kafka 3.6.0 or later (or 2.8.2.tiered); client 3.0.0 or later to create a topic with tiered storage; not on `kafka.t3.small`. |
| Retention | `retention.ms` is mandatory per tiered topic, minimum 3 days. `local.retention.ms` (or `.bytes`) sets how long data stays on the brokers and must be lower than `retention.ms`. The default of -2 keeps the data locally for the whole retention. |
| Topic type | **No compacted topics**: `cleanup.policy` must be `delete`, and it cannot be changed after the topic is created. |
| Reversibility | Tiered storage can be turned off per topic, but **not re-enabled** for that topic, and not turned off for the whole cluster. |
| Segment size | Minimum segment size of 48 MiB or roll time of 10 minutes for tiered topics; the cluster default `log.segment.bytes` becomes 128 MiB. |
| Clients | Do not use `isolation.level=read_committed` for tiered data unless the application really uses transactions. First reads from the cold tier have higher latency, then it is sequential. |
| Tooling | `kafka-log-dirs` shows only the local part, so disk monitoring needs the CloudWatch metrics (section 6). |

Effects on the settings in the table above: on a tiered-storage cluster AWS's default for `unclean.leader.election.enable` is already `false`, but keep setting it explicitly. If you use tiered storage, add `retention.ms`, and `local.retention.ms` where wanted, to the topic standard in section 4.

## 4. Topic standard: make the settings stick

Because the cluster default only covers topics that do not say otherwise, enforce the standard where topics are created:

- **Create topics as code**, in a reviewed repository, and never by a client creating it implicitly.
- **Every topic states** `replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, the partition count, and the retention (`retention.ms` or `retention.bytes`).
- **Choose the partition count** from page 04 (consumer parallelism) and from the cluster limit in section 5. You cannot reduce it later.
- **Check existing topics.** Run `kafka-topics.sh --bootstrap-server <brokers> --describe` and verify replication factor, ISR and configuration of each topic; a topic with RF 1 or `min.insync.replicas=1` silently breaks the guarantee for its users.
- **Retention costs disk.** Consuming does not delete data; only retention does. Choose it per topic, and note that with RF 3 each retained byte is stored three times.

**How to create topics on MSK** (the options, requirements, IAM permissions and rules for changing or deleting topics) is described on [page 06: Creating Kafka topics on MSK](06-creating-kafka-topics-on-msk.md).

## 5. Sizing a 3-broker cluster

Start from the AWS sizing and pricing spreadsheet and the load test of our own workload. 

**Partitions.** AWS recommends, per broker and including leader and follower replicas:

| Broker size | Recommended partitions per broker | Maximum that still allows update operations |
|---|---|---|
| m5, m7g or m8g `large` and `xlarge` | 1,000 | 1,500 |
| `2xlarge` | 2,000 | 3,000 |
| `4xlarge` and larger | 4,000 | 6,000 |

**Decision (2026-12-21):** we will use the `m7g.large` family and size for our brokers.

With 3 brokers and RF 3 every broker holds every partition, so **the total number of partitions across all topics should stay below the figure for your broker size**: about 1,000 in total on `m7g.large`, for example 100 topics with 10 partitions.

**CPU.** AWS strongly recommends keeping `CPU User + CPU System` under 60 % so the cluster can absorb a broker failure, patching or a rolling update; if exceeded, its first option is the next larger broker size. When one of three brokers is lost, only the leader-side work of the survivors grows (producer requests and consumer reads, +50 %; replication and disk work stay about the same, figure 2; our reasoning, not a measurement), so overall CPU rises by less than 50 %, depending on the workload. Treat 60 % as a steady-state ceiling, size so that normal peak load stays clearly below it, and **measure the real increase in the broker-reboot test** (section 9). A returning broker catching up adds load as well.

![Table of the work a surviving broker does when one of three brokers fails: data received and written unchanged, leader work up by half, replication to followers down by a quarter](diagrams/05-broker-load-after-failure.png)

*Figure 2: when one of three brokers fails, only the leader-side work of the survivors grows. Our reasoning for evenly spread load.*

**Disk.**

- Alarm on `KafkaDataLogsDiskUsed` at 85 % and then add storage, shorten retention or delete unused topics.
- MSK storage auto-scaling grows the volume on a target utilization; AWS notes that a scaling action can happen only once every 6 hours and that **storage cannot be reduced**. Start with a right-sized volume, and set a maximum so a runaway topic does not grow your bill without limit.
- With RF 3 on 3 brokers, the disk of **each** broker holds the full retained data set, so the needed volume per broker is the retained data size plus headroom, not a third of it.

**Network.** Plan producer ingress and consumer egress per broker from the sizing spreadsheet. Inbound network per broker is roughly the total ingress (each broker receives all producer data), and consumers add outbound traffic on top of replication.

## 6. Monitoring and alarms

MSK sends metrics to CloudWatch once per minute; the **monitoring level** decides how many. The four levels, each adding to the previous, are `DEFAULT`, `PER_BROKER`, `PER_TOPIC_PER_BROKER` and `PER_TOPIC_PER_PARTITION`. `DEFAULT` is free and covers every alarm below, including consumer lag; the higher levels add detail per broker, topic or partition and are charged by CloudWatch, so raise the level only when you need it (for example to find which topic causes the load). Also send broker logs to CloudWatch Logs or S3. If you scrape with Prometheus, use an interval of 60 seconds or more (AWS: lower intervals can cause high CPU).

| Alarm | Threshold | Meaning |
|---|---|---|
| `CpuUser + CpuSystem` (CloudWatch metric math), per broker | above 60 % average (AWS) | No headroom for failure or patching. |
| `KafkaDataLogsDiskUsed`, per broker | 85 % or more (AWS) | Disk is filling. |
| `HeapMemoryAfterGC`, per broker | above 60 % (AWS) | Kafka memory pressure; the cluster can become unavailable. |
| `UnderMinIsrPartitionCount` | above 0 *(our threshold)* | Writes to these partitions are currently being **rejected**. Page this one. |
| `OfflinePartitionsCount` | above 0 *(our threshold)* | Partitions without a leader, so no reads or writes. Page this one. |
| `UnderReplicatedPartitions` | above 0 for more than a few minutes *(our threshold)* | A replica is behind or a broker is gone. Expected briefly during a rolling update. |
| `ActiveControllerCount` | cluster total different from 1 *(our threshold)* | Controller problem. AWS says that for KRaft clusters created on 4.1 or later this CloudWatch metric is the way to watch the controllers, because their JMX metrics are not reachable. |
| `PartitionCount` per broker | above the recommended value for the size | See section 5. |
| `ClientConnectionCount` per broker | approaching 3,000 if IAM authentication is used (AWS quota) | Connection quota; see page 01, section 2. |
| Consumer lag (`MaxOffsetLag`, `SumOffsetLag`, `EstimatedMaxTimeLag`) | per application | Page 04, section 5. Available at the `DEFAULT` level once a consumer group has consumed from the topic. AWS notes that these metrics need ASCII-only consumer group names. |

Also monitor the client side (for producers `record-error-rate`, `record-retry-rate`, `request-latency-avg`, `records-per-request-avg`; for consumers `records-lag-max`, `rebalance-latency-avg`, `commit-rate`; for both `connection-creation-rate` and `connection-count`). Transient retries during a broker failover are normal; `record-send-rate` shows whether producers keep making progress.

## 7. Security baseline (needs review)

- **Network:** place the brokers in private subnets, one per Availability Zone, and allow client access only through security groups. Do not expose the cluster to the internet unless there is a documented need. *(check: our network design, VPC connectivity to the clients.)*
- **Encryption in transit:** MSK allows TLS-only client traffic and encrypts broker traffic by default (TLS 1.2; TLS 1.3 on provisioned clusters through a security policy). Keep **TLS only**, no plaintext; AWS notes it costs some CPU and a few milliseconds.
- **Encryption at rest:** always on. Use a customer-managed KMS key if our rules require control of the key; otherwise MSK creates an AWS-managed key.
- **Authentication and authorization:** every client authenticates; MSK supports IAM access control, SASL/SCRAM, and mutual TLS. Use one deliberately and combine it with ACLs or IAM policies per topic and consumer group. *(check: which method we standardise on. It also determines the connection quota above.)*
- **Certificates:** AWS renews them automatically (every 13 months). On standard brokers the cluster is in `MAINTENANCE` state during renewal, so update operations are blocked; producing and consuming continue.
- **Secrets:** never put passwords in application configuration files; use Secrets Manager. (The sample files under `infra/security` in this repository carry development passwords for the local test stack; they are not for production.)

## 8. Operations and failure behaviour

- **Rolling updates:** for size changes, version upgrades and patching, MSK takes one broker offline at a time and moves leadership to the others (a size update typically takes 10 to 15 minutes per broker, AWS). ISR is 2 meanwhile and writes continue; clients see leader changes and retry, which is what the retry and timeout settings on page 01, section 2 are for.
- **Never start planned work while a broker is already down.** With 3 brokers and `min.insync.replicas=2`, a second broker offline stops all writes (section 1).
- **Scaling out:** add brokers in multiples of the zone count (3 more keeps one per zone), then move partitions with `kafka-reassign-partitions.sh` (AWS: at most 10 partitions per call). This adds replication load, so not above about 70 % CPU. AWS's option 2 (add brokers and add partitions to unkeyed topics) causes less load. Cruise Control helps balance load.
- **Zone failure:** one broker per zone means a zone loss equals one broker down. The cluster keeps accepting writes (our reasoning from sections 1 and 2).
- **Region failure:** a single cluster is a single region. If we need cross-region recovery, AWS offers MSK Replicator. *(check: our recovery time and recovery point requirements.)*
- **Kafka is not a backup.** Retention removes data and a deleted topic is gone. Keep the source of truth, or a copy, somewhere else if the data cannot be recreated.
- **Version upgrades:** rolling and irreversible. Test on pre-production, upgrade clients first if the release notes require it, and follow the AWS version-upgrade best practices. *(check: that AWS page was not read for this page.)*

## 9. Prove it works before go-live

We need to test the following scenarios, in a pre-production cluster of the same shape:

| Test | Expected result |
|---|---|
| **Reboot one broker** (MSK console or API) while the load test runs | Producers see retries but no errors that reach the application; no acknowledged record is lost; consumers continue. `UnderReplicatedPartitions` rises and falls back to 0. **Record the CPU of the two surviving brokers**: this is the real value for the headroom question in section 5. |
| **Rolling broker size change or patch** under load | Same as above, for every broker in turn. AWS recommends exactly this: test client configurations while brokers restart under peak load. |
| **Two brokers unavailable** (for example by blocking traffic with security groups) | Producers get `NotEnoughReplicas` errors that your application handles (report to the caller, dead-letter store); nothing is acknowledged. The `UnderMinIsrPartitionCount` alarm fires. After recovery, no acknowledged record is missing. |
| **Fill a topic** to see the disk alarm and the storage scaling react | Alarm at 85 %, storage scales if configured. |
| **Consumer restart and rebalance** during failover | No loss; duplicates are handled. |
| **Reset a consumer group to `earliest`** on a large topic | CPU and lag stay within limits. |

## 10. Go-live checklist

**Cluster**
- [ ] 3 Standard brokers in 3 Availability Zones, one per zone; Kafka 4.2.x (latest supported), KRaft mode.
- [ ] Effective broker configuration read back after creation (section 3).
- [ ] End-of-support date of the chosen version known, and a yearly upgrade planned.
- [ ] Custom configuration attached: `auto.create.topics.enable=false`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, `default.replication.factor=3`.
- [ ] `allow.everyone.if.no.acl.found=false` and ACLs (or IAM policies) in place.
- [ ] Broker size chosen from the sizing spreadsheet and a load test; steady-state CPU well below 60 %.
- [ ] Total partition count (all topics, times RF, divided by 3 brokers) below the recommended number for the size.
- [ ] Storage sized for retention x RF, auto-scaling with a maximum, alarm at 85 %.
- [ ] TLS-only client access, authentication method decided, KMS key decided.
- [ ] Broker logs enabled; alarms from section 6 created and routed to an owner.

**Topics**
- [ ] All topics created from code with RF 3, `min.insync.replicas=2`, explicit partitions and retention.
- [ ] Existing topics checked with `kafka-topics.sh --describe`.

**Clients**
- [ ] Producer and consumer settings are correct.
- [ ] Bootstrap list contains a broker from each zone.
- [ ] Clients are singletons, restart in batches, and close cleanly on shutdown.
- [ ] Client-side metrics are monitored.

**Proof**
- [ ] Broker reboot, rolling update and two-brokers-down tests passed (section 9).
- [ ] A named owner for alarms, patch windows and capacity.
