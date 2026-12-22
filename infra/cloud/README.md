# Two-machine load test on AWS Lightsail

Runs the ATU Proxy load tests across two machines, so the path crosses a real network:

| Machine | Runs |
|---|---|
| **Source machine** | the source cluster (3 brokers), the ATU Proxy, the Load client |
| **Target machine** | the Asset Hub Proxy, the target cluster (3 brokers, target topic and dead-letter topic), Schema Registry |

Both are Lightsail instances in `eu-central-1`, in one availability zone, talking over private IPs. Each cluster is
the same 3-broker setup as `infra/docker-compose.yml` (replication factor 3, min ISR 2), so the three replicas of a
cluster share one machine and one disk. Say so when you quote the numbers.

## Before you start

1. Install the AWS CLI and sign in (`aws configure` or `aws sso login`). The scripts never read `~/.aws`; the CLI does.
2. Choose the instance plan. `./provision.sh` with an empty `BUNDLE_ID` in `config.env` lists the plans with at least
   4 vCPU and 16 GB. Prefer one that is not burstable: sustained load drains the CPU credits of a burstable plan and
   throttles it, which looks like a ceiling.

## Run

```sh
cd infra/cloud
./provision.sh                 # creates 2 instances, a key pair and the firewall rules. Costs money until teardown.
./run.sh                       # builds, starts everything, runs atu-drain, atu-latency and an ingest ramp
./run.sh --no-build --tests latency     # repeat one test
./run.sh --no-build --label linger10 --hub-arg --assethub.kafka.producer.linger.ms=10   # change a producer setting
./teardown.sh                  # deletes the instances and the key pair
```

`run.sh` copies the results to `loadtest-results/cloud-<timestamp>/`: the Load client's JSON and console output, the
ATU Proxy and Asset Hub Proxy logs, and `environment.txt` (CPU, memory, Java, round trip between the machines).

## How the load client is pointed at two clusters

`--bootstrap-servers` is the source cluster, `--target-bootstrap-servers` the target cluster (default: the same, so
single-machine runs are unchanged), `--atu-proxy-target` the Asset Hub Proxy address for the ATU Proxy it starts.
The ATU Proxy reads the source cluster, sends over gRPC to the target machine and writes dead letters to the target
cluster. The Load client produces the source data and reads the target topic for the loss check and the latency
observer, so one clock stamps the send and the arrival.

## Firewall

SSH is open to your public IP only. Kafka (9092 to 9094) and gRPC (9090) on the target machine are open to the
source machine's private IP only. Nothing is open to the internet; the services have no authentication.

## Things to know

- Lightsail's firewall also filters private traffic. `run.sh` checks that the source machine reaches the target
  machine's ports before it starts a test and stops with a clear message if not.
- The private key is written to `infra/cloud/.state/` (git-ignored, mode 600) and deleted by `teardown.sh`.
- Disk: three replicas share one disk per machine. `run.sh` stops a test when less than 20 GB is free. Topics keep
  data for 2 hours.
- `teardown.sh` deletes everything on the machines. Copy anything you want first; `run.sh` copies the results itself.
