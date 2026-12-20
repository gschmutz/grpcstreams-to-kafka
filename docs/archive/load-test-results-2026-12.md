# Load test results (archived, December 2026)

> **Archived on 2026-12-20.** These are the results of the first load-test series: the laptop matrix (`SampleEvent` and `DataItem`), the ATU Proxy drain and latency tests, and the two AWS Lightsail runs. They are kept as history and for the figures other documents quote. The current baseline series, started from scratch with the `DataItem` only, is in [../load-test-results.md](../load-test-results.md).


Hand-written summary of notable runs, as decided in [load-testing-design.md](../load-testing-design.md) (Q13). Raw per-run JSON files stay out of git (`loadtest-results/`). Numbers are for comparing configurations with each other on this machine, not a capacity promise for production.

## Method

- **Client**: `asset-hub-proxy-loadtest` (the Load client). One closed-loop stage finds the ceiling, then open-loop stages run at 25, 50, 75, 90, 100 and 115 % of that ceiling, then up to 3 bisection stages between the highest passing and the lowest failing rate. Each stage has a 10 s warm-up, a 30 s measured window (shorter than the 20 s / 60 s defaults, to fit the matrix) and a 5 s cool-down before it.
- **Sustainable rate**: the highest open-loop stage where every message was acked OK, no stream failed, the achieved rate was at least 95 % of target, and p99 Ack latency was at most 100 ms. Latency is measured from the intended send time, so queueing in the client counts.
- **Loss check**: after every run the topic was read back and every OK-acked message id was checked to be stored exactly once.
- **Payload**: random text per key (a `string` field cannot carry raw random bytes), so it does not collapse under compression. An earlier sweep used a repeated character, which flattered compression; its figures are superseded and not listed here.
- **Service defaults**: `acks=all`, idempotence on, one shared producer, `linger.ms=5`, `batch.size=64 KB`, `compression.type=lz4`, in-flight limit 1000 per stream. Topic `ingest-events`: 3 partitions, replication factor 3, `min.insync.replicas=2`.
- **Client defaults used unless a row says otherwise**: 4 streams over 1 connection, 1024 B payload, 1000 distinct keys.

## Environment

Everything on one laptop: Mac OS X aarch64, 18 cores, Java 21 (client heap up to 12 GB), the service as a plain JVM, the Load client as a plain JVM, and the platys stack (3 Kafka brokers, Schema Registry, Kafka UI) in Docker (OrbStack). The three components compete for the same CPU, memory and loopback network.

The topic was recreated once, between the main matrix and the zstd runs: before, retention was 7 days and the topic had grown to about 98 GB per broker; afterwards retention is 2 hours with 128 MB segments (`infra/scripts/jikkou/topics-spec.yml`).

## Results

Sustainable rate is in messages per second; the ceiling is the closed-loop rate with the same settings.

| Configuration | Ceiling | Sustainable rate |
|---|---|---|
| **Baseline** (4 streams, 1 KB, linger 5 ms, lz4), run 1 | 87,968 | 63,226 |
| Baseline, run 2 | 90,788 | 80,005 |
| Baseline, run 3 | 91,784 | 80,884 |
| 1 stream | 43,359 | 33,331 |
| 16 streams | 98,347 | 77,447 |
| 64 streams, 1 connection | 91,868 | **87,274** |
| 64 streams, 8 connections | 76,009 | 42,754 |
| 100 B payload | 97,861 | 80,734 |
| 10 KB payload | 23,227 | 26,711 (lower bound, see below) |
| `linger.ms=0` | 76,936 | 64,914 |
| `linger.ms=20` | 88,060 | 80,354 |
| compression off | 87,091 | 51,709 |
| **zstd**, run 1 | 94,173 | 82,989 |
| zstd, run 2 | 92,791 | 81,771 |
| zstd, run 3 | 92,323 | 83,089 |
| **lz4 on the fresh topic**, run 1 | 91,678 | 82,510 |
| lz4, fresh topic, run 2 | 89,466 | 82,754 |
| lz4, fresh topic, run 3 | 88,982 | 83,418 |
| **No batching** (`linger.ms=0`, `batch.size=0`), run 1 | 9,649 | 6,633 |
| No batching, run 2 | 10,164 | 6,351 |
| No batching, run 3 | 9,835 | 6,760 |
| *First attempt, noisy machine (not comparable, see below):* | | |
| `linger.ms=10`, 3 partitions, runs 1 / 2 / 3 | 93,204 / 76,437 / 78,881 | 78,640 / none / none |
| 6 partitions, `linger.ms=5`, runs 1 / 2 / 3 | 73,288 / 81,466 / 91,488 | none / none / 62,897 |
| 6 partitions, `linger.ms=10`, runs 1 / 2 / 3 | 93,343 / 93,522 / 92,096 | 71,757 / 78,908 / none |
| *Rerun with the metrics jar, same session:* | | |
| 3 partitions, `linger.ms=5`, run 1 | 83,054 | 76,824 |
| 3 partitions, `linger.ms=5`, run 2 | 92,613 | 81,613 |
| 3 partitions, `linger.ms=5`, run 3 | 84,891 | 74,809 |
| 3 partitions, `linger.ms=10`, run 1 | 91,378 | 42,832 (one-off stall) |
| 3 partitions, `linger.ms=10`, run 2 | 90,426 | 82,512 |
| 3 partitions, `linger.ms=10`, run 3 | 90,375 | 82,465 |
| 6 partitions, `linger.ms=5`, run 1 | 90,893 | 62,488 |
| 6 partitions, `linger.ms=5`, run 2 | 96,678 | 79,758 |
| 6 partitions, `linger.ms=5`, run 3 | 94,107 | 79,401 |
| 6 partitions, `linger.ms=10`, run 1 | 96,169 | 82,945 |
| 6 partitions, `linger.ms=10`, run 2 | 93,384 | 82,293 |
| 6 partitions, `linger.ms=10`, run 3 | 96,862 | 81,726 |

The loss check was clean in all 59 runs: every OK-acked message was stored exactly once, with 0 missing, 0 duplicated and 0 stored-but-never-acked.

## What the numbers say

- **No loss, at any rate.** The Ack guarantee held in every run, including past saturation. Beyond the knee the service queues: latency grows to hundreds of milliseconds and then seconds, but no message is lost or duplicated and no error Ack was produced.
- **Run-to-run noise is large.** The same baseline gave 63,226, 80,005 and 80,884. Baseline run 1 had a one-off stall (p99 of 926 ms at 65,975/s, while runs 2 and 3 passed 68,000/s with p99 around 23 ms). Treat differences below roughly 20 % as noise. The knee is sharp: just below it p99 is 10–30 ms, just above it 100–300 ms.
- **A single stream is the limit on the client side.** One stream topped out at about 43,000/s (33,331/s sustainable). Four streams already reach the roughly 90,000/s ceiling of the whole setup, and 64 streams on one connection gave the best sustainable rate (87,274/s).
- **More connections did not help.** 64 streams over 8 connections sustained 42,754/s, against 87,274/s over one connection, and were unstable (p99 of 6.6 s at 57,006/s). On a laptop where everything shares the CPU, extra connections add overhead; keep to one connection per client unless a measurement says otherwise.
- **Payload size matters little until it is large.** 100 B (80,734/s) sustained the same as 1 KB (about 80,000/s), so the limit is the work per message, not the bytes. 10 KB lowers the ceiling to 23,227/s (about 230 MB/s). The 10 KB run passed every stage, including the 115 % one, so its 26,711/s is a lower bound and the knee was not found; the closed-loop ceiling underestimates it.
- **Linger trades latency against throughput.** `linger.ms=0` gives the lowest latency (p50 2–4 ms against 4–8 ms) but sustains less (64,914/s), probably because batches are smaller. `linger.ms=20` costs latency at low rates (p50 about 14 ms at 22,000/s) and sustains the same as the baseline (80,354/s). The default of 5 ms is a reasonable middle.
- **Compression off sustained less** (51,709/s against a baseline median of 80,005/s). This is one run, below even the weakest baseline repeat (63,226/s), so it is probably real, but the size of the effect is not established.

## lz4 against zstd

On the fresh topic (2 hour retention) zstd sustained 82,989, 81,771 and 83,089 messages/s (ceilings 94,173, 92,791, 92,323) and lz4 sustained 82,510, 82,754 and 83,418 (ceilings 91,678, 89,466, 88,982). **The two codecs are indistinguishable here** (about 1 % apart, inside the run-to-run spread). The earlier impression that zstd was 4 % better, and the wide spread of the first three lz4 baselines (63,226 to 80,884), came from the grown 98 GB topic, not from the codec. Choose by other criteria (CPU, compression ratio on real payloads); this test does not separate them.

## No batching

With `linger.ms=0` and `batch.size=0` (every record sent in its own request) the service sustained 6,633, 6,351 and 6,760 messages/s, about 12 times less than with batching (about 82,500/s). Latency is lower, p50 0.5 to 0.8 ms against 4 to 5 ms, but throughput per producer collapses because every message costs a broker round trip with `acks=all`. Batching is what makes the high-throughput requirement reachable; `linger.ms=0` alone is not the same thing, because the producer still batches whatever accumulates while a request is in flight (64,914/s in the main matrix).

## Linger 10 ms and 6 partitions

**First attempt (noisy machine).** The first linger 10 and 6-partition runs hit tail-latency stalls late in the session: p99 was 110 to 340 ms at every rate, even at 2,000 messages/s where p50 stayed at 5 to 8 ms. The stalls also hit a plain linger 5 baseline on 3 partitions, so they came from the laptop (load average 10 to 13, a browser using a lot of CPU), not from the configuration. Those figures are listed in the table for the record and are not used below.

**Rerun** with the metrics jar (12 runs, 3 per configuration; all passed the loss check). Producer metrics were scraped every 10 s; the batch figures below are averages over each whole run, including its low-rate stages, so they understate the batches near the ceiling:

| Configuration | Ceiling | Sustainable rate | Batch size (compressed, per partition) | Records per request |
|---|---|---|---|---|
| 3 partitions, linger 5 | 83,054 to 92,613 | 74,809 to 81,613 | about 38 to 40 KB | about 99 to 111 |
| 3 partitions, linger 10 | 90,375 to 91,378 | 82,465 to 82,512 (one stall at 42,832) | about 45 to 53 KB | about 109 to 152 |
| 6 partitions, linger 5 | 90,893 to 96,678 | 62,488 to 79,758 | about 20 to 23 KB | about 101 to 123 |
| 6 partitions, linger 10 | 93,384 to 96,862 | 81,726 to 82,945 | about 39 to 40 KB | about 225 to 233 |

- **Linger 10 is slightly better and more stable than linger 5.** Sustainable rates cluster at about 82,000/s for both partition counts, against 75,000 to 82,000/s (3 partitions) and 62,000 to 80,000/s (6 partitions) for linger 5. The batches are fuller (more records per request), at the cost of about 4 to 5 ms more latency (p50 9 to 13 ms).
- **Six partitions raise the ceiling a little**, by about 5 % (about 95,000/s against about 90,000/s). The effect is small compared with the run-to-run spread; the limit on this laptop is still the shared CPU.
- **Six partitions make batches smaller at the same linger**: about half the bytes per batch (20 to 23 KB against 38 to 40 KB at linger 5), because the same record stream is split across twice as many partitions and each batch has less time to fill. Doubling the linger to 10 ms brings the 6-partition batches back to the 3-partition size at 5 ms. This is why 6 partitions at linger 5 sustained less and varied more.
- **Compression ratio** was 0.33 to 0.46 on the random-text payload for every configuration (compressed size over raw).
- Linger 5 on 3 partitions (the service default) still sustains about 75,000 to 82,000/s; linger 10 is worth considering as the default if latency of a few milliseconds more is acceptable.

## DataItem message (`ceon.asset.v1.DataItem`)

The sample message was replaced by `DataItem` (asset UUID as the Kafka key). Two profiles, both on a fresh 3-partition topic with the default settings (4 streams, linger 5 ms, lz4):

- **1 KB value** (the old payload size, now in the `value` field), 3 runs: sustainable 75,972, 83,464 and 83,615 messages/s, ceilings 86,210 to 88,017. The same as the `SampleEvent` baselines (about 82,500/s): the message change did not move throughput.
- **Telemetry profile** (`--telemetry`), 1 run: a message like a real ATU reading, with `idx`, `value` (a number as text, for example `"22.887"`), `timestamp` and `ingestion` changing per message and `quality=1`, `state=1`, `cfg_id=23`. Ceiling 101,586, **sustainable 81,902 messages/s** (p99 94.8 ms, the 91,426/s stage failed with p99 of 855 ms). The loss check was clean (21.5 million messages). Batches averaged about 6 KB compressed with about 149 records per request and a compression ratio of 0.27.

Sizes of one telemetry message:

| Part | Bytes |
|---|---|
| `DataItem` serialized (Protobuf) | 69 |
| Kafka value (Confluent wire format: magic byte, 4 byte schema id, message index, then the 69 bytes) | 75 |
| Kafka key (the asset UUID as text) | 36 |
| Kafka header `message-id` | about 25 |

At the sustainable rate that is only about 6 MB/s of values. With messages this small the limit is the number of messages (the work per message), not the data volume, which is consistent with 100 B and 1 KB payloads sustaining the same rate earlier.

## ATU Proxy drain test

The load client's `atu-drain` command pre-fills `atu-data` with 5,000,000 JSON messages (telemetry-like: asset UUID as key, numeric `value`, changing `idx`, `timestamp` and `ingestion`, 1000 assets), starts the ATU Proxy on a fresh consumer group pointed at the start of that data, and measures how fast it drains the backlog into the Asset Hub Proxy. It then reads `ingest-events` back and checks that every source record arrived (by the message id `source/atu-data/<partition>/<offset>`). Default settings everywhere: 3 source partitions (so 3 streams), 1000 in flight per stream, Asset Hub Proxy with linger 5 ms and lz4, all on the same laptop. A drain is closed-loop, so the rate is a ceiling and not a sustainable rate: it has no latency criterion.

| Run | Drain time | Overall rate | Steady rate (10 to 90 %) | Loss check |
|---|---|---|---|---|
| Before the fix (see below) | 172.7 s | 28,803 msg/s | 30,276 msg/s | clean |
| After the fix, run 1 | 28.9 s | 170,802 msg/s | 174,327 msg/s | clean |
| After the fix, run 2 | 30.1 s | 163,680 msg/s | 174,513 msg/s | clean |
| After the fix, run 3 | 29.0 s | 169,753 msg/s | 179,663 msg/s | clean |

All four runs stored every one of the 5,000,000 records exactly once (0 missing, 0 duplicates). "Overall" starts at the first offset commit; "steady" is the rate between 10 and 90 % of the backlog.

**The first run found a bug in the ATU Proxy.** The rate was almost exactly 3 streams times 10,000 messages/s. A full stream pauses its partition at the in-flight cap (1000), and the poll loop only resumed it on its next iteration, which waited up to the 100 ms poll timeout while every partition was paused: 1000 records per stream per 100 ms. The loop now polls with a 2 ms timeout while any partition is paused. The rate went up about 6 times, and `AtuProxyIT#aFullStreamResumesPromptlyWhenAcksFreeSlots` guards against the regression (it fails with the old behavior).

The fixed rate (about 175,000/s) is higher than the telemetry ceiling measured with the direct load client (101,586/s, 4 streams). That suggests the load client itself, which times every message and builds a Protobuf message per send, was part of the limit in the earlier direct tests, and that the ceilings in the sections above are lower bounds for the Asset Hub Proxy. That is a hypothesis; it was not tested separately. It also needs care: the drain ignores latency, so the sustainable rate at a 100 ms p99 limit will be lower than the drain rate.

## ATU Proxy end-to-end latency test

The `atu-latency` command is open loop. A paced producer writes the same JSON messages as the drain test to `atu-data` at a fixed rate (linger 5 ms on the source producer), the ATU Proxy forwards them over its 3 streams, and an observer reads `ingest-events`. Each record carries its source partition and offset in the message id, so the observer looks up the intended send time of that record. The latency is the time from the intended send time (not the actual one, which avoids coordinated omission) to the record being readable in `ingest-events`. Each stage has a 10 s warm-up, a 30 s measured window and a 5 s cool-down; only records sent in the measured window count. A stage passes with p99 at or below 200 ms, at least 95 % of the target rate produced, at least 99.9 % of the measured records arrived, and everything delivered after the stage. Default settings, one laptop.

| Target (msg/s) | Produced/s | p50 ms | p90 ms | p99 ms | p99.9 ms | max ms | Result |
|---|---|---|---|---|---|---|---|
| 25,000 | 25,000 | 9.6 | 13.0 | 36.3 | 43.7 | 49.2 | pass |
| 50,000 | 50,000 | 9.8 | 13.2 | 36.3 | 42.3 | 46.6 | pass |
| 100,000 | 100,000 | 10.0 | 13.7 | 39.8 | 46.8 | 58.3 | pass |
| 150,000 | 150,015 | 16.3 | 203.1 | 310.8 | 321.8 | 333.6 | fail |

The loss check over the whole run was clean: 13,000,600 produced, 13,000,600 distinct records arrived, 0 missing, 0 duplicate deliveries, 0 produce failures. The highest sustainable rate end to end is 100,000 messages/s at a 200 ms p99 limit, about 57 % of the drain ceiling (about 175,000/s), as expected for a latency criterion.

Below the knee the latency is flat: p50 about 10 ms, which is mostly the two 5 ms linger waits (source producer and Asset Hub Proxy producer) plus the commit-after-Ack path. At 150,000 msg/s the p90 jumps from 13 ms to 203 ms while the rate is still reached, so a queue builds up and then empties: the pipeline runs close to its ceiling, and the same laptop is also running the producer and the observer. The knee lies between 100,000 and 150,000 msg/s; it was not narrowed down.

## Two-machine run (AWS Lightsail)

Setup: [infra/cloud/README.md](../../infra/cloud/README.md). The source cluster, the ATU Proxy and the Load client run on the **source machine**; the Asset Hub Proxy and the target cluster (plus Schema Registry) run on the **target machine**. Both are in `eu-central-1a`, 0.39 ms apart over private IPs, on non-burstable memory-optimized plans, Ubuntu 24.04, Java 21. Each cluster is the 3-broker KRaft setup of the laptop runs (replication factor 3, min ISR 2, `acks=all`), so the three replicas of a cluster share one machine and one disk. The Asset Hub Proxy ran with the Schema Registry serializer, as in the laptop runs. Raw output is in `loadtest-results/cloud-*/` (git-ignored).

| Run | Source machine | Target machine |
|---|---|---|
| 1 | `m_xlarge_1_0`: 4 vCPU (2 cores), 32 GB | `m_xlarge_1_0`: 4 vCPU, 32 GB |
| 2 | `m_2xlarge_1_0`: 8 vCPU, 64 GB | `m_xlarge_1_0`: 4 vCPU, 32 GB |

**Drain** (run 1, 5,000,000 messages): all delivered, none missing or duplicated; 56.4 s, 88,000 msg/s overall and 103,000 msg/s steady (laptop: about 110,000 to 175,000).

**Plain ingest ramp** (run 1, 16 streams, 1 KiB, from the source machine to the Asset Hub Proxy): every open-loop stage passed up to 50,149 msg/s with p99 at most 30 ms and no errors; 16,725,708 acked and stored, none missing or duplicated. 50,149 msg/s is a lower bound: the ramp stops at 115 % of a closed-loop ceiling (43,609 msg/s) that was itself distorted by a 2 s p99.

**End-to-end latency**, intended send time to arrival in `ingest-events`, limit p99 of 200 ms. The loss check was clean in every run (13,000,600 produced, all arrived, none missing or duplicated).

| Target (msg/s) | Run 1 p99 ms | Run 1 result | Run 2 p99 ms | Run 2 result | Laptop p99 ms |
|---|---|---|---|---|---|
| 25,000 | 2,310 to 11,141 | FAIL | 3,748 | FAIL | 36.3 |
| 50,000 | 93.4 to 122.6 | PASS | 25.2 | PASS | 36.3 |
| 100,000 | 15,565 to 18,367 | FAIL | 71.4 | PASS | 39.8 |
| 150,000 | 37,683 to 39,584 | FAIL | 12,517 | FAIL | 310.8 |

Run 1 was done twice with the same pattern. Sustainable rate: 50,000 msg/s in run 1, **100,000 msg/s in run 2** (the laptop: 100,000).

What the CPU and disk samples show (`vmstat`, `iostat`, `pidstat` every 5 s):
- Run 1: the source machine was 80 to 87 % busy with a run queue of up to 12 and 28 % of the time in the kernel; the target machine was 60 to 75 % idle. The ATU Proxy used 1.3 to 2.1 cores, the three brokers 0.6 to 0.8, the Load client 0.4 to 0.5 cores. Disk utilization was at most 39 % with almost no I/O wait, and no CPU was stolen. A 4-vCPU source machine was CPU bound, so the 100,000 msg/s failure in run 1 is a limit of that machine, not of the design.
- Run 2: with 8 vCPU the source machine averaged 54 % idle over the test and 100,000 msg/s passed at p99 71 ms (laptop 39.8 ms, the difference may come from the network and shared cores, which was not measured).

Open in this run:
- **The 25,000 msg/s stage fails in every run** (p50 about 11 to 16 ms, but p90 and p99 in seconds), while the stages after it pass. It is the first stage, so it looks like a one-time stall at the start (a cold ATU Proxy, a first connection, or a first rebalance) that the 10 s warm-up does not cover. This is not tested. It also failed in the 4-vCPU runs, so it is not the CPU limit. Until it is understood, read the 25,000 row as "first stage", not as "25,000 msg/s does not work".
- **150,000 msg/s fails on both source sizes**, as on the laptop: the system builds a backlog above about 100,000 msg/s.
- Drain and the ingest ramp were run on the 4-vCPU source machine only.

## Producer settings on two machines (AWS Lightsail)

The same two-machine setup as above (source machine `m_2xlarge_1_0`, 8 vCPU; target machine `m_xlarge_1_0`, 4 vCPU; fresh instances, 0.14 ms apart), with the Asset Hub Proxy's producer changed one setting at a time. All runs: `drain`, `latency` and the plain `ingest` ramp (16 streams, 1 KiB) with CPU and disk sampling, lz4, 3 partitions on the target topic. `run.sh` logs the producer settings it started the Asset Hub Proxy with; they are in each run's `environment.txt`. Nothing was lost or duplicated in any test of any run.

| Run | Setting changed from the default | Results folder (`loadtest-results/`, git-ignored) |
|---|---|---|
| baseline | none: `linger.ms=5`, `batch.size=64 KB` | `cloud-...-baseline-linger5-lz4` |
| linger 10 | `linger.ms=10` | `cloud-...-linger10-lz4`, plus `...-linger10-lz4-ingest-rerun` |
| batch 256 KB | `batch.size=262144` | `cloud-...-batch256k-lz4`, plus `...-batch256k-lz4-ingest-rerun` |
| baseline 2 | none, run last on the same machines | `cloud-...-baseline2-linger5-lz4` |

**The two baselines differ a lot from each other**, so read a single run of anything else with that spread in mind. Drain steady rate 108,950 against 134,274 msg/s (23 %), p99 at 100,000 msg/s 156.7 against 48.1 ms, ingest ceiling 37,365 against 31,480 msg/s.

**Drain** (5,000,000 messages through the ATU Proxy):

| Run | Time | Steady rate (10 to 90 % of the backlog) |
|---|---|---|
| baseline | 54.3 s | 108,950 msg/s |
| baseline 2 | 42.2 s | 134,274 msg/s |
| linger 10 | 43.2 s | 129,335 msg/s |
| batch 256 KB | 44.2 s | 133,361 msg/s |

**End-to-end latency**, p99 in ms (limit 200). All runs: 100,000 msg/s sustainable, 150,000 fails with a backlog of about 12 to 14 s.

| Run | 25,000 | 50,000 | 100,000 | 150,000 |
|---|---|---|---|---|
| baseline | 823.8 FAIL | 19.5 | 156.7 | 13,353 FAIL |
| baseline 2 | 15.6 | 16.8 | 48.1 | 12,026 FAIL |
| linger 10 | 19.4 | 20.7 | 125.1 | 14,344 FAIL |
| batch 256 KB | 16.0 | 15.2 | 35.7 | 13,730 FAIL |

**Direct ingest ramp** (client to Asset Hub Proxy, 16 streams; the ramp tops out at 115 % of the closed-loop ceiling and stops at the first failing stage):

| Run | Closed-loop ceiling | Sustainable rate (p99 at most 100 ms) |
|---|---|---|
| baseline | 37,365 msg/s | 36,897 msg/s |
| baseline 2 | 31,480 msg/s | 33,841 msg/s |
| linger 10 | 36,517 msg/s (rerun) | 41,994 msg/s (rerun; the ramp's maximum) |
| batch 256 KB | 63,360 msg/s, then 48,077 msg/s (rerun) | 54,386 msg/s (rerun) |

What this shows:
- **A 256 KB batch raises the direct ingest rate beyond the spread of the baselines**: ceiling 48,000 to 63,000 against 31,000 to 37,000, sustainable 54,386 against 33,841 to 36,897 msg/s. `batch.size` counts uncompressed bytes, and at these rates a 64 KB batch fills in about 2 ms, so it is sent before `linger.ms` expires; a larger batch lets the producer batch more. The cause was not measured in these runs (no producer batch metrics were scraped).
- **`linger.ms=10` is not distinguishable from the baselines**: ceiling 33,211 to 36,517 against 31,480 to 37,365, sustainable 41,994 against 33,841 to 36,897 (that run reached the ramp's maximum, so it is a lower bound). One run each cannot separate this from the baseline spread.
- **The ATU path (drain and latency) shows no difference between the settings**: drain 129,000 to 134,000 against 108,950 and 134,274 for the baselines; p99 at 100,000 msg/s 35.7, 125.1 against 156.7 and 48.1. The 256 KB result (35.7 ms) is the lowest but sits inside the baselines' range. The ATU path uses 3 streams and the bottleneck there is not shown by these tests.

Caveats:
- **Rerun and aborted runs.** The SSH connection to the source machine dropped during the ingest ramp of the first `linger 10` run (its drain and latency finished), so that ramp was rerun alone. The first `batch 256 KB` ingest ramp failed its first open stage (p99 227.5 ms), after which the ramp searched downward and reported 13,860 msg/s, which is an artefact of the ramp stopping at the first failure; it was rerun alone, and the ceiling of the first run is the only figure of it that is quoted above.
- **The first latency stage.** The 25,000 msg/s stage failed in the first baseline (the first run on the fresh instances), and passed in the five runs after it. Earlier on other fresh instances it failed in every run, also in a repeat on the same instances. The cause is still unknown.
- Single runs per configuration, except the baselines. The two instances ran for about 2.6 hours for the whole series, about $1.60 at the list prices.

## Open points

- Batch-size metrics were averaged over whole runs. Scraping them only during the closed-loop ceiling stage would show the batches at saturation.
- The 10 KB payload needs higher rate steps (for example `--fractions` up to 1.5) to find its knee.
- The end-to-end latency test ran once through the default stages on one shared laptop. The knee between 100,000 and 150,000 msg/s is not narrowed down, and the source producer, ATU Proxy, Asset Hub Proxy, Kafka and the observer all compete for the same CPUs.
- Still not tested: the in-flight limit (`ingest.max-in-flight`), `batch.size`, the default 20 s / 60 s windows, and soak runs.
- All of this ran on one shared laptop. A capacity figure needs the service, the Load client and Kafka on separate machines (Q4, option B or C in the design).
