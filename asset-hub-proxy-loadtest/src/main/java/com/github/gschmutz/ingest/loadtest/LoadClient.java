package com.github.gschmutz.ingest.loadtest;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.ITypeConverter;
import picocli.CommandLine.Option;

/**
 * The Load client. It finds the ceiling with one closed-loop stage, then walks open-loop stages at fixed rates
 * and reports the Sustainable rate: the highest stage where every message was acked OK and p99 Ack latency stayed
 * under the limit. Afterwards it reads the topic back to prove every OK-acked message is stored exactly once.
 */
@Command(name = "asset-hub-proxy-loadtest", mixinStandardHelpOptions = true, version = "0.1.0",
        description = "Load test the Ingest Service over real gRPC streams.")
public class LoadClient implements Callable<Integer> {

    @Option(names = "--target", defaultValue = "localhost:9090", description = "Ingest Service host:port")
    String target;

    @Option(names = "--streams", defaultValue = "4", description = "Concurrent streams (default: ${DEFAULT-VALUE})")
    int streams;

    @Option(names = "--connections", defaultValue = "1",
            description = "HTTP/2 connections the streams share (default: ${DEFAULT-VALUE})")
    int connections;

    @Option(names = "--payload-bytes", defaultValue = "1024", description = "Payload size (default: ${DEFAULT-VALUE})")
    int payloadBytes;

    @Option(names = "--keys", defaultValue = "1000",
            description = "Distinct Kafka keys to spread over partitions (default: ${DEFAULT-VALUE})")
    int keys;

    @Option(names = "--compressible-payload",
            description = "Use the same repeated character as payload (compresses to almost nothing). Default: "
                    + "random text per key")
    boolean compressiblePayload;

    @Option(names = "--telemetry",
            description = "Send small telemetry-like data items (numeric value, changing idx, timestamp and ingestion "
                    + "per message) instead of a payload of --payload-bytes")
    boolean telemetry;

    @Option(names = "--fractions", split = ",", defaultValue = "0.25,0.5,0.75,0.9,1.0,1.15",
            description = "Open-loop stages as fractions of the ceiling (default: ${DEFAULT-VALUE})")
    List<Double> fractions;

    @Option(names = "--refine-steps", defaultValue = "3",
            description = "After the ramp, bisect between the highest passing and the lowest failing rate this "
                    + "many times (default: ${DEFAULT-VALUE})")
    int refineSteps;

    @Option(names = "--cooldown", defaultValue = "5s", converter = DurationConverter.class,
            description = "Pause before each open-loop stage (default: ${DEFAULT-VALUE})")
    Duration cooldown;

    @Option(names = "--rates", split = ",",
            description = "Total messages/s of each open-loop stage, comma separated. Default: fractions of the "
                    + "ceiling found by the closed-loop stage")
    List<Integer> rates;

    @Option(names = "--warmup", defaultValue = "20s", converter = DurationConverter.class,
            description = "Unmeasured warm-up per stage (default: ${DEFAULT-VALUE})")
    Duration warmup;

    @Option(names = "--measure", defaultValue = "60s", converter = DurationConverter.class,
            description = "Measured window per stage (default: ${DEFAULT-VALUE})")
    Duration measure;

    @Option(names = "--ceiling-measure", defaultValue = "15s", converter = DurationConverter.class,
            description = "Measured window of the closed-loop ceiling stage (default: ${DEFAULT-VALUE})")
    Duration ceilingMeasure;

    @Option(names = "--window", defaultValue = "1000",
            description = "Per-stream in-flight messages in the closed-loop stage (default: ${DEFAULT-VALUE})")
    int window;

    @Option(names = "--p99-limit-ms", defaultValue = "100",
            description = "A stage passes only if p99 Ack latency is within this (default: ${DEFAULT-VALUE})")
    long p99LimitMs;

    @Option(names = "--continue-after-failure", description = "Keep running stages after the first failing one")
    boolean continueAfterFailure;

    @Option(names = "--skip-ceiling", description = "Skip the closed-loop stage (requires --rates)")
    boolean skipCeiling;

    @Option(names = "--bootstrap-servers",
            description = "Kafka bootstrap servers; enables the loss check after the run")
    String bootstrapServers;

    @Option(names = "--topic", defaultValue = "ingest-events", description = "Topic to check (default: ${DEFAULT-VALUE})")
    String topic;

    @Option(names = "--results-dir", defaultValue = "loadtest-results",
            description = "Where the JSON result of the run is written (default: ${DEFAULT-VALUE})")
    Path resultsDir;

    public static void main(String[] args) {
        if (args.length > 0 && args[0].equals("atu-latency")) {
            // java -jar asset-hub-proxy-loadtest.jar atu-latency ...: steady-rate end-to-end latency of the ATU Proxy chain
            System.exit(new CommandLine(new AtuLatencyLoad()).execute(java.util.Arrays.copyOfRange(args, 1, args.length)));
        }
        if (args.length > 0 && args[0].equals("atu-drain")) {
            // java -jar asset-hub-proxy-loadtest.jar atu-drain ...: the drain test of the ATU Proxy
            System.exit(new CommandLine(new AtuDrainLoad()).execute(java.util.Arrays.copyOfRange(args, 1, args.length)));
        }
        System.exit(new CommandLine(new LoadClient()).execute(args));
    }

    @Override
    public Integer call() throws Exception {
        if (skipCeiling && (rates == null || rates.isEmpty())) {
            throw new CommandLine.ParameterException(new CommandLine(this), "--skip-ceiling needs --rates");
        }
        String runId = UUID.randomUUID().toString().substring(0, 8);
        long limitMicros = p99LimitMs * 1000;
        System.out.printf("run %s: %d streams over %d connection(s), %s, target %s%n", runId, streams,
                connections, telemetry ? "telemetry messages" : payloadBytes + " B payload", target);

        if (telemetry) {
            var sample = StageRunner.telemetryItem(com.ceon.asset.v1.DataItem.newBuilder()
                    .setAssetUuid(UUID.randomUUID().toString()).build());
            System.out.printf("telemetry message: %d B serialized DataItem, e.g. %s%n", sample.getSerializedSize(),
                    sample.toString().replace('\n', ' '));
        }

        LossCheck lossCheck = bootstrapServers == null ? null : new LossCheck(bootstrapServers, topic);
        if (lossCheck != null) {
            lossCheck.snapshotStart();
        }

        List<ManagedChannel> channels = new ArrayList<>();
        for (int i = 0; i < connections; i++) {
            channels.add(ManagedChannelBuilder.forTarget(target).usePlaintext().build());
        }
        var runner = new StageRunner(channels, streams, window, payloadBytes, keys, runId, compressiblePayload, telemetry);
        List<StageResult> results = new ArrayList<>();
        int number = 0;
        try {
            List<Integer> stageRates = rates;
            if (!skipCeiling) {
                var ceiling = runner.run(new StageSpec(number++, StageSpec.Mode.CLOSED, 0,
                        Duration.ofSeconds(5), ceilingMeasure));
                results.add(ceiling);
                System.out.println(ResultWriter.console(ceiling, limitMicros));
                if (stageRates == null || stageRates.isEmpty()) {
                    int max = (int) ceiling.ackRatePerSecond();
                    stageRates = fractions.stream().map(f -> (int) (max * f)).toList();
                }
            }
            Integer sustainable = null;
            Integer lowestFailure = null;
            for (int rate : stageRates) {
                var result = runOpenStage(runner, number++, rate, results, limitMicros);
                if (result.passed(limitMicros)) {
                    sustainable = Math.max(sustainable == null ? 0 : sustainable, rate);
                } else {
                    lowestFailure = lowestFailure == null ? rate : Math.min(lowestFailure, rate);
                    if (!continueAfterFailure) {
                        break;
                    }
                }
            }
            // Refinement: bisect between the highest pass and the lowest failure above it.
            int low = sustainable == null ? 0 : sustainable;
            Integer high = lowestFailure != null && lowestFailure > low ? lowestFailure : null;
            for (int i = 0; i < refineSteps && high != null && high - low > 200; i++) {
                int mid = (low + high) / 2;
                var result = runOpenStage(runner, number++, mid, results, limitMicros);
                if (result.passed(limitMicros)) {
                    low = mid;
                    sustainable = mid;
                } else {
                    high = mid;
                }
            }

            LossCheck.Report loss = null;
            if (lossCheck != null) {
                System.out.println("reading the topic back for the loss check ...");
                loss = lossCheck.verify(runId, results);
                System.out.printf("loss check: %,d acked OK, %,d stored, %,d acked but missing, %,d duplicated, "
                        + "%,d stored but never acked%n", loss.ackedOk(), loss.storedForRun(),
                        loss.ackedButMissing(), loss.duplicated(), loss.storedButNotAcked());
            } else {
                System.out.println("loss check skipped (no --bootstrap-servers)");
            }

            Path file = ResultWriter.write(resultsDir, runId, config(), results, limitMicros, sustainable, loss);
            System.out.println(sustainable == null
                    ? "no open-loop stage was sustainable"
                    : String.format("sustainable rate: %,d messages/s (p99 <= %d ms, no errors)", sustainable, p99LimitMs));
            System.out.println("result: " + file);
            return sustainable != null && (loss == null || loss.clean()) ? 0 : 1;
        } finally {
            for (ManagedChannel channel : channels) {
                channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
            }
        }
    }

    private StageResult runOpenStage(StageRunner runner, int number, int rate, List<StageResult> results,
            long limitMicros) throws InterruptedException {
        Thread.sleep(cooldown.toMillis());
        var result = runner.run(new StageSpec(number, StageSpec.Mode.OPEN, rate, warmup, measure));
        results.add(result);
        System.out.println(ResultWriter.console(result, limitMicros));
        result.errorSamples().forEach(e -> System.out.println("    " + e));
        return result;
    }

    private Map<String, Object> config() {
        var config = new LinkedHashMap<String, Object>();
        config.put("target", target);
        config.put("streams", streams);
        config.put("connections", connections);
        config.put("payloadBytes", payloadBytes);
        config.put("payloadKind", telemetry ? "telemetry (numeric value, varying fields)"
                : compressiblePayload ? "compressible (repeated character)" : "random text");
        config.put("refineSteps", refineSteps);
        config.put("cooldownSeconds", cooldown.toSeconds());
        config.put("keys", keys);
        config.put("warmupSeconds", warmup.toSeconds());
        config.put("measureSeconds", measure.toSeconds());
        config.put("closedLoopWindowPerStream", window);
        config.put("topic", bootstrapServers == null ? "(loss check off)" : topic);
        return config;
    }

    /** Accepts 500ms, 20s, 2m or an ISO-8601 duration. */
    static final class DurationConverter implements ITypeConverter<Duration> {
        @Override
        public Duration convert(String value) {
            String v = value.trim().toLowerCase();
            if (v.startsWith("pt")) {
                return Duration.parse(v);
            }
            int i = 0;
            while (i < v.length() && (Character.isDigit(v.charAt(i)) || v.charAt(i) == '.')) {
                i++;
            }
            double n = Double.parseDouble(v.substring(0, i));
            return switch (v.substring(i)) {
                case "ms" -> Duration.ofMillis((long) n);
                case "", "s" -> Duration.ofMillis((long) (n * 1000));
                case "m" -> Duration.ofMillis((long) (n * 60_000));
                default -> throw new IllegalArgumentException("Unknown duration unit in '" + value + "'");
            };
        }
    }
}
