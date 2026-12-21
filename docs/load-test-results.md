# Load test results: producer settings, one laptop and two AWS machines

Results of the second load-test series (December 2026), started from scratch after the first series was archived ([archive/load-test-results-2026-12.md](archive/load-test-results-2026-12.md)). How the tests work is in [load-testing-design.md](load-testing-design.md). Raw per-run files stay out of git (`loadtest-results/`); the figures below are copied from them.

The question: how do `linger.ms` and `batch.size` of the Asset Hub Proxy's Kafka producer change throughput and latency, with the current Protobuf schema (`DataItem`) only? The same matrix ran twice, once with everything on one laptop and once on the two AWS Lightsail machines, so the two can be compared.

## Method

**Matrix.** 7 configurations, 3 repeats each, 21 runs per environment, order shuffled within each round.

| Configuration | `linger.ms` | `batch.size` |
|---|---|---|
| nobatch | 0 | 0 |
| l5-b64k, l5-b256k | 5 | 64 KB, 256 KB |
| l20-b64k, l20-b256k | 20 | 64 KB, 256 KB |
| l50-b64k, l50-b256k | 50 | 64 KB, 256 KB |

Everything else is the default: `acks=all`, idempotence, `compression.type=lz4`, Schema Registry serialization, 3 partitions on every topic. `batch.size` counts uncompressed bytes.

**Per run** (fresh topics, freshly started Asset Hub Proxy with the settings above), three tests in this order, each with its own loss check:

1. `atu-drain`: 5,000,000 telemetry-like JSON messages pre-filled into `atu-data`, drained by the ATU Proxy (3 streams, one per source partition). Closed loop, so the rate is a ceiling. Reported: the steady rate (10 % to 90 % of the backlog).
2. `atu-latency`: open loop, stages of 25,000, 50,000, 100,000 and 150,000 msg/s, 10 s warm-up and 30 s measured each. A stage passes with p99 at or below 200 ms from the intended send time to the record being readable in `ingest-events`. Reported: the highest passing rate.
3. Direct ingest ramp (`--streams 16 --telemetry`): the Load client talks gRPC to the Asset Hub Proxy; 69-byte `DataItem` messages. Ceiling stage, then open-loop stages at fractions of the ceiling (20 s warm-up, 60 s measured), p99 limit 100 ms. Reported: the sustainable rate.

**Environments.**

- Laptop: Mac, Apple silicon (aarch64), 18 cores, Java 21. Asset Hub Proxy (4 GB heap), ATU Proxy and Load client (8 GB heap) as plain JVMs; one three-broker Kafka cluster (RF 3, min ISR 2) and Schema Registry in Docker. One cluster holds the source and the target topics. A background load of 4 to 6 (endpoint-security scanners) was always present; the runner waited for a 1-minute load average below 4 before each run. The laptop slept once, for about 10 hours, in the middle of round 1; the run in progress started after the wake-up and agrees with its repeats.
- AWS Lightsail, `eu-central-1a`, private IPs: source machine `m_2xlarge_1_0` (8 vCPU, 64 GB; source cluster, ATU Proxy, Load client) and target machine `m_xlarge_1_0` (4 vCPU, 32 GB; Asset Hub Proxy, target cluster, Schema Registry). Intel Xeon Platinum 8259CL, Java 21, 3 brokers per machine.
- Code: commit `27f35f0` plus the matrix scripts (`infra/scripts/loadtest-matrix.sh` for the laptop, `infra/cloud/matrix.sh` for AWS).

Run-to-run spread is shown as median (min to max) over the three repeats.

## Results: laptop

| Configuration | Drain, steady (msg/s) | End to end, highest passing (msg/s) | Direct ingest, sustainable (msg/s) | p50 at 25,000 msg/s (ms) |
|---|---|---|---|---|
| nobatch | 10,960 (10,800 to 10,990) | none passed | 6,609 (6,560 to 6,757) | 44,335 |
| l5-b64k | 183,460 (181,070 to 190,846) | 150,000 (100,000 to 150,000) | 78,859 (76,319 to 80,331) | 9.7 |
| l5-b256k | 177,534 (176,191 to 192,395) | 150,000 | 77,160 (77,157 to 77,539) | 9.7 |
| l20-b64k | 128,275 (126,169 to 129,674) | 100,000 | 77,274 (77,166 to 77,348) | 18.1 |
| l20-b256k | 127,015 (126,143 to 131,988) | 100,000 | 77,200 (77,080 to 77,363) | 18.2 |
| l50-b64k | 55,310 (55,156 to 55,348) | 50,000 | 78,177 (77,936 to 78,418), 2 runs | 32.9 |
| l50-b256k | 55,991 (55,156 to 56,145) | 50,000 | 77,210 (74,286 to 77,740) | 32.7 |

## Results: two AWS machines

| Configuration | Drain, steady (msg/s) | End to end, highest passing (msg/s) | Direct ingest, sustainable (msg/s) | p50 at 25,000 msg/s (ms) |
|---|---|---|---|---|
| nobatch | timed out after 30 min at about 97 %, no rate | none passed | 2,480 (2,411 to 2,571) | 241,435 |
| l5-b64k | 134,584 (131,794 to 137,881) | 100,000 | 73,080 (72,337 to 75,400) | 9.7 |
| l5-b256k | 136,163 (128,021 to 138,297) | 100,000 | 74,122 (70,286 to 77,769) | 9.7 |
| l20-b64k | 120,951 (107,823 to 124,235) | 100,000 | 73,355 (69,318 to 75,222) | 17.7 |
| l20-b256k | 122,094 (118,916 to 122,761) | 100,000 | 72,010 (70,773 to 75,181) | 17.7 |
| l50-b64k | 57,898 (57,611 to 57,985) | 50,000 | 72,350 (69,594 to 73,725) | 32.7 |
| l50-b256k | 57,405 (57,403 to 57,709) | 50,000 | 70,746 (70,360 to 72,279) | 32.8 |

## Findings

- **No loss anywhere.** Every drain and every direct ingest run has 0 missing and 0 duplicated records. The latency tests report records "missing" only in runs whose last stage overloaded the pipeline (linger.ms 50 and no batching); there the records were still queued when the 60 s wait ended. Nothing was re-read afterwards, so "still queued" is the likely reading, not a verified one.
- **`batch.size` makes no difference between 64 KB and 256 KB.** Telemetry messages are 69 bytes, so a batch holds far less than 64 KB before the linger time ends. The two sizes agree within the run-to-run spread in every column.
- **`linger.ms` decides the path through the ATU Proxy.** The drain rate falls from about 180,000 (laptop) or 135,000 (AWS) msg/s at 5 ms, to about 128,000 or 121,000 at 20 ms, to about 55,000 or 58,000 at 50 ms. The end-to-end rate falls from 150,000 or 100,000 to 100,000 to 50,000 msg/s. The p50 latency at low rates grows with the linger time (about 10, 18 and 33 ms). A plausible cause, not tested: the ATU Proxy allows 1,000 unacknowledged records per stream and each Ack waits for the producer batch, so one stream moves at most about 1,000 / `linger.ms` records per second (20,000 at 50 ms, 60,000 for the 3 source partitions). The numbers at 50 ms (55,000 to 58,000) fit this.
- **Direct ingest does not depend on any of the settings that batch.** It sustains 77,000 to 79,000 msg/s on the laptop and 71,000 to 75,000 on AWS for all six batching configurations, with a very small spread on the laptop. The flat figure points to a limit that does not depend on the producer settings. The first guess, the Load client, was tested and mostly ruled out (see the two-client test below); the drain test, which does not use that client, reaches 180,000 msg/s on the laptop, and why the two paths differ is not resolved.
- **No batching is unusable for this workload.** One request per record gives 6,600 msg/s direct ingest and 11,000 msg/s drain on the laptop, and 2,500 msg/s on AWS. On AWS the cause is probably the network round trip plus replication per request; this was not tested. The default (5 ms) or lower is the better choice for the ATU path; a larger linger costs throughput through the ATU Proxy without helping direct ingest.
- **The laptop is faster than the two machines for drain and end to end at 5 ms** (180,000 against 135,000 drain; 150,000 against 100,000 end to end), as expected when no network is involved. At 20 and 50 ms the two are close, because the cap there comes from the linger time.

## Is the Load client the limit of direct ingest? Two-client test (laptop)

The direct ingest figure is lower than the drain and end-to-end figures. To test whether the Load client (it builds a Protobuf message and timestamps every send) is the limit, the direct ingest test was run on the laptop with one client (16 streams) and with two clients at the same time (8 streams each), against one Asset Hub Proxy at the default settings. Script: `infra/scripts/loadtest-twoclients.sh`.

| Test | One client, 16 streams | Two clients, 8 streams each |
|---|---|---|
| Closed-loop ceiling | 111,090 msg/s | 62,638 + 63,038 = 125,676 msg/s (+13 %) |
| Open loop, 60,000 msg/s in total | pass, p99 71 ms and 63 ms (2 runs) | fail, p50 207 and 185 ms, p99 921 and 765 ms (2 runs) |
| Open loop, 80,000 msg/s | fail, p99 260 and 237 ms | not reached (the ramp stops at the first failing stage) |

- A second client lifts the closed-loop ceiling by only 13 %, so the Load client is not the main limit of the direct ingest test.
- One client passes 60,000 msg/s and fails 80,000 msg/s at the 100 ms limit; the direct ingest figures in the tables above (77,000 to 79,000 msg/s) lie in this range, close to the knee where p99 rises quickly.
- Two clients at 30,000 msg/s each failed the first stage with a p99 of 765 to 921 ms, in both runs, although one client passes the same total rate with a p99 of 63 to 71 ms. This is not explained (two HTTP/2 connections instead of one, and two JVMs on the same laptop, are untested guesses).
- The first run of the open-loop part overlapped with editing a file on the laptop, so it was repeated with nothing else running; the repeat gives the same result.
- Conclusion: the direct ingest limit seems to lie in the Asset Hub Proxy and Kafka path on the shared laptop. Treat the direct ingest figure as a property of this test setup, not as the capacity of the Asset Hub Proxy. Why the ATU path reaches 183,000 msg/s on a drain, above the direct closed-loop ceiling of about 111,000 msg/s, was not resolved.

## Gaps and caveats

- Laptop l50-b64k, repeat 1: the direct ingest test did not run (the Load client timed out fetching topic metadata); its drain and latency tests ran. Its ingest figure is therefore from 2 runs.
- AWS no-batching: the drain test hit its 30-minute limit before finishing (97 % forwarded), so there is no drain rate. The highest rate it showed was below 3,000 msg/s.
- The "end to end" rate for no batching is "none passed" because even the 25,000 msg/s stage overloaded the pipeline.
- Both environments had fixed 3-partition topics. More source partitions would raise the ATU Proxy's ceiling (one stream per partition); this was not tested.
- CPU and disk samples of the AWS runs (`vmstat`, `iostat`, `pidstat`) were collected but are not analysed here.
- The laptop had a constant background load from security software, so its absolute figures are noisier than AWS. The repeats are close, though, so the comparisons between configurations hold.
