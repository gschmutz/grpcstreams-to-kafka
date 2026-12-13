# Load test results

Hand-written summary of notable runs, as decided in [load-testing-design.md](load-testing-design.md) (Q13). Raw per-run JSON files stay out of git (`loadtest-results/`). Numbers are for comparing configurations with each other on this machine, not a capacity promise for production.

## Method

- **Client**: `ingest-loadtest` (the Load client). One closed-loop stage finds the ceiling, then open-loop stages run at 25, 50, 75, 90, 100 and 115 % of that ceiling, then up to 3 bisection stages between the highest passing and the lowest failing rate. Each stage has a 10 s warm-up, a 30 s measured window (shorter than the 20 s / 60 s defaults, to fit the matrix) and a 5 s cool-down before it.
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

The loss check was clean in all 15 runs: every OK-acked message was stored exactly once, with 0 missing, 0 duplicated and 0 stored-but-never-acked.

## What the numbers say

- **No loss, at any rate.** The Ack guarantee held in every run, including past saturation. Beyond the knee the service queues: latency grows to hundreds of milliseconds and then seconds, but no message is lost or duplicated and no error Ack was produced.
- **Run-to-run noise is large.** The same baseline gave 63,226, 80,005 and 80,884. Baseline run 1 had a one-off stall (p99 of 926 ms at 65,975/s, while runs 2 and 3 passed 68,000/s with p99 around 23 ms). Treat differences below roughly 20 % as noise. The knee is sharp: just below it p99 is 10–30 ms, just above it 100–300 ms.
- **A single stream is the limit on the client side.** One stream topped out at about 43,000/s (33,331/s sustainable). Four streams already reach the roughly 90,000/s ceiling of the whole setup, and 64 streams on one connection gave the best sustainable rate (87,274/s).
- **More connections did not help.** 64 streams over 8 connections sustained 42,754/s, against 87,274/s over one connection, and were unstable (p99 of 6.6 s at 57,006/s). On a laptop where everything shares the CPU, extra connections add overhead; keep to one connection per client unless a measurement says otherwise.
- **Payload size matters little until it is large.** 100 B (80,734/s) sustained the same as 1 KB (about 80,000/s), so the limit is the work per message, not the bytes. 10 KB lowers the ceiling to 23,227/s (about 230 MB/s). The 10 KB run passed every stage, including the 115 % one, so its 26,711/s is a lower bound and the knee was not found; the closed-loop ceiling underestimates it.
- **Linger trades latency against throughput.** `linger.ms=0` gives the lowest latency (p50 2–4 ms against 4–8 ms) but sustains less (64,914/s), probably because batches are smaller. `linger.ms=20` costs latency at low rates (p50 about 14 ms at 22,000/s) and sustains the same as the baseline (80,354/s). The default of 5 ms is a reasonable middle.
- **Compression off sustained less** (51,709/s against a baseline median of 80,005/s). This is one run, below even the weakest baseline repeat (63,226/s), so it is probably real, but the size of the effect is not established.

## lz4 against zstd

The three zstd runs sustained 82,989, 81,771 and 83,089 messages/s, with ceilings of 94,173, 92,791 and 92,323. The three lz4 baselines sustained 63,226, 80,005 and 80,884, with ceilings of 87,968, 90,788 and 91,784. On the median zstd is about 4 % higher (82,989 against 80,005) and its three runs are much closer together.

**This is not a clean comparison.** The zstd runs happened after the topic was recreated, on a fresh topic with about 15 GB per broker, while the baselines ran on a topic that had grown to about 98 GB with 7-day retention. Part of the difference, and of the narrower spread, may come from the disk and not from the codec. What the data supports: zstd is at least as good as lz4 here and not worse; it does not support a claim of a better codec. To settle it, rerun lz4 on the fresh topic, three times, with the same settings.

## Open points

- Rerun the lz4 baseline three times on the current (2 hour, 128 MB segment) topic, to make the lz4 against zstd comparison fair.
- The 10 KB payload needs higher rate steps (for example `--fractions` up to 1.5) to find its knee.
- Still not tested: the in-flight limit (`ingest.max-in-flight`), `batch.size`, the default 20 s / 60 s windows, and soak runs.
- All of this ran on one shared laptop. A capacity figure needs the service, the Load client and Kafka on separate machines (Q4, option B or C in the design).
